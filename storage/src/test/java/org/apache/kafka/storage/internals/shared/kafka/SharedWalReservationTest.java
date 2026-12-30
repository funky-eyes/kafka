/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.storage.internals.shared.kafka;

import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.storage.internals.log.LogConfig;
import org.apache.kafka.storage.internals.shared.SharedStorageEngine;
import org.apache.kafka.storage.internals.shared.metadata.SharedPartitionId;
import org.apache.kafka.storage.internals.shared.wal.SharedWal;
import org.apache.kafka.storage.internals.shared.wal.WalAppendResult;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SharedWalReservationTest {
    private static final SharedPartitionId PARTITION = new SharedPartitionId(1, 2, 0);

    @Test
    void durableOnlyAppendUsesTheBatchPathEvenWhenEarlyReservationIsSupported() throws Exception {
        SharedWal wal = mock(SharedWal.class);
        when(wal.supportsEarlyReservation()).thenReturn(true);
        var durable = new CompletableFuture<List<WalAppendResult>>();
        when(wal.appendBatch(anyList())).thenReturn(durable);
        try (var storage = new SharedStorageEngine(wal)) {
            var batch = new SharedStorageEngine.OwnedDataBatch(1, 0, 0, ByteBuffer.wrap(new byte[] {1}));
            var result = storage.appendOwnedBatchGroup(PARTITION, List.of(batch));
            verify(wal).appendBatch(anyList());
            verify(wal, never()).submitBatch(anyList());
            assertFalse(result.isDone());
            IOException failure = new IOException("WAL write failed");
            durable.completeExceptionally(failure);
            assertSame(failure, assertThrows(CompletionException.class, result::join).getCause());
        }
    }

    @Test
    void scopeReusesPrivateSuccessButPreservesAnEarlierObserver() {
        var tracker = new PartitionDurableOffsetTracker(1, 0, Runnable::run, 4, 4096);
        var admitted = CompletableFuture.<Void>completedFuture(null);
        try (var scope = SharedAppendScope.open(tracker, PARTITION, 1)) {
            scope.bindWalReservation(admitted);
            assertSame(admitted, scope.walReserved());
        }
        try (var scope = SharedAppendScope.open(tracker, PARTITION, 1)) {
            var observer = scope.walReserved();
            scope.bindWalReservation(admitted);
            assertSame(observer, scope.walReserved());
            assertTrue(observer.isDone());
            observer.join();
        }
    }

    @Test
    void cancellingObserversCannotCancelTheWalOrPublishKafkaState() throws Exception {
        var admission = new CompletableFuture<Void>();
        var durable = new CompletableFuture<List<WalAppendResult>>();
        SharedWal wal = mock(SharedWal.class);
        when(wal.supportsEarlyReservation()).thenReturn(true);
        when(wal.submitBatch(anyList())).thenReturn(new SharedWal.AppendSubmission(admission, durable));
        var tracker = new PartitionDurableOffsetTracker(1, 0, Runnable::run, 4, 4096);
        try (var storage = new SharedStorageEngine(wal);
             var scope = SharedAppendScope.open(tracker, PARTITION, 1)) {
            var batch = new SharedStorageEngine.OwnedDataBatch(1, 0, 0, ByteBuffer.wrap(new byte[] {1}));
            var result = storage.submitOwnedBatchGroup(PARTITION, List.of(batch));
            scope.bindWalReservation(result.reserved());
            assertTrue(scope.walReserved().cancel(false));
            assertFalse(result.reserved().isDone());
            assertTrue(result.reserved().cancel(false));
            assertFalse(admission.isDone());
            assertTrue(admission.complete(null));
            assertFalse(durable.isDone());
            assertFalse(scope.published().isDone());
            IOException failure = new IOException("publication failed");
            scope.fail(failure);
            assertSame(failure, assertThrows(CompletionException.class, scope.published()::join).getCause());
            durable.completeExceptionally(failure);
        }
    }

    @Test
    void immediateReservationAvoidsDependentStages() throws Exception {
        CompletableFuture<Void> admitted = new CompletableFuture<>() {
            @Override
            public CompletableFuture<Void> whenComplete(BiConsumer<? super Void, ? super Throwable> action) {
                throw new AssertionError("Completed admission should not register another callback");
            }
        };
        admitted.complete(null);
        var durable = new CompletableFuture<List<WalAppendResult>>();
        SharedWal wal = mock(SharedWal.class);
        when(wal.supportsEarlyReservation()).thenReturn(true);
        when(wal.submitBatch(anyList())).thenReturn(new SharedWal.AppendSubmission(admitted, durable));
        var tracker = new PartitionDurableOffsetTracker(1, 0, Runnable::run, 4, 4096);
        try (var storage = new SharedStorageEngine(wal);
             var scope = SharedAppendScope.open(tracker, PARTITION, 1)) {
            var batch = new SharedStorageEngine.OwnedDataBatch(1, 0, 0, ByteBuffer.wrap(new byte[] {1}));
            var submission = storage.submitOwnedBatchGroup(PARTITION, List.of(batch));
            scope.bindWalReservation(admitted);
            assertNotSame(admitted, submission.reserved());
            assertTrue(submission.reserved().isDone());
            assertTrue(scope.walReserved().isDone());
            assertFalse(submission.durable().isDone());
            IOException failure = new IOException("later WAL write failed");
            durable.completeExceptionally(failure);
            assertSame(failure, assertThrows(CompletionException.class, submission.durable()::join).getCause());
            submission.reserved().join();
            scope.walReserved().join();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void reservationRelayPreservesLateFailureAndCancellation(boolean cancel) throws Exception {
        var admission = new CompletableFuture<Void>();
        var durable = new CompletableFuture<List<WalAppendResult>>();
        SharedWal wal = mock(SharedWal.class);
        when(wal.supportsEarlyReservation()).thenReturn(true);
        when(wal.submitBatch(anyList())).thenReturn(new SharedWal.AppendSubmission(admission, durable));
        var tracker = new PartitionDurableOffsetTracker(1, 0, Runnable::run, 4, 4096);
        try (var storage = new SharedStorageEngine(wal);
             var scope = SharedAppendScope.open(tracker, PARTITION, 1)) {
            var batch = new SharedStorageEngine.OwnedDataBatch(1, 0, 0, ByteBuffer.wrap(new byte[] {1}));
            var submission = storage.submitOwnedBatchGroup(PARTITION, List.of(batch));
            scope.bindWalReservation(submission.reserved());
            assertFalse(scope.walReserved().isDone());
            IOException failure = new IOException("reservation failed");
            if (cancel) {
                admission.cancel(false);
                assertTrue(scope.walReserved().isCancelled());
            } else {
                admission.completeExceptionally(failure);
                assertTrue(scope.walReserved().isCompletedExceptionally());
                assertSame(failure, assertThrows(CompletionException.class, scope.walReserved()::join).getCause());
            }
            durable.completeExceptionally(failure);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void scopedAppendStillWaitsForPublication(boolean scoped, @TempDir Path dir) throws Exception {
        var durable = new CompletableFuture<List<WalAppendResult>>();
        SharedWal wal = mock(SharedWal.class);
        when(wal.supportsEarlyReservation()).thenReturn(true);
        when(wal.submitBatch(anyList())).thenReturn(
            new SharedWal.AppendSubmission(CompletableFuture.completedFuture(null), durable));
        var tracker = new PartitionDurableOffsetTracker(1, 0, Runnable::run, 4, 4096);
        MemoryRecords records = MemoryRecords.withRecords(0L, Compression.NONE, 1, new SimpleRecord(100L, new byte[] {7}));
        var result = List.of(new WalAppendResult(0L, 60 + records.sizeInBytes()));
        try (var storage = new SharedStorageEngine(wal);
             var segment = SharedLogSegment.open(dir.toFile(), 0L, new LogConfig(new Properties()),
                 new MockTime(), storage, PARTITION, false, "")) {
            if (scoped) {
                try (var scope = SharedAppendScope.open(tracker, PARTITION, 1)) {
                    segment.append(0, records);
                    assertTrue(scope.hasReservation());
                    assertTrue(scope.walReserved().isDone());
                    durable.complete(result);
                    assertEquals(0, tracker.confirmedOffset());
                    scope.publish();
                }
            } else {
                var observed = segment.appendTracked(0, records, tracker, 1);
                assertTrue(observed.cancel(false));
                assertFalse(durable.isDone());
                durable.complete(result);
                assertTrue(observed.isCancelled());
            }
            assertEquals(1, tracker.confirmedOffset());
        }
    }
}
