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
package org.apache.kafka.storage.internals.shared.wal;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.Condition;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class CoordinatedRingWalAdapterTest {
    private static final int BLOCK_BYTES = 4096;
    private static final long LINGER_NANOS = TimeUnit.SECONDS.toNanos(30);

    @TempDir
    Path dir;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void thresholdEndsLinger(boolean fullByBytes) throws Exception {
        // Two single-record groups each need a DATA header and a GROUP_COMMIT marker.
        int payloadBudget = BLOCK_BYTES - AlignedWalBlockCodec.HEADER_BYTES - 4 * WalRecordCodec.HEADER_BYTES;
        int maxGroups = fullByBytes ? 3 : 2;
        try (var wal = CoordinatedRingWalAdapter.createWithBankedCheckpoints(dir.resolve("threshold"),
                 new FileChannelWalIoBackend(), BLOCK_BYTES, BLOCK_BYTES, LINGER_NANOS, maxGroups, BLOCK_BYTES)) {
            var first = wal.submitBatch(List.of(WalRecord.data(1, 2, 0, 1, 0, 0, new byte[1])));
            first.reserved().get(1, TimeUnit.SECONDS);
            assertThrows(TimeoutException.class, () -> first.durable().get(100, TimeUnit.MILLISECONDS));

            int secondSize = fullByBytes ? payloadBudget - 1 : 1;
            var second = wal.submitBatch(List.of(WalRecord.data(1, 2, 0, 1, 1, 1, new byte[secondSize])));
            second.reserved().get(1, TimeUnit.SECONDS);
            var firstLocation = first.durable().get(5, TimeUnit.SECONDS).get(0);
            var secondLocation = second.durable().get(5, TimeUnit.SECONDS).get(0);
            assertTrue(firstLocation.offset() < secondLocation.offset());
            assertEquals(1, wal.blockStats().blocks());
            assertEquals(2, wal.blockStats().groups());
        }
    }

    @Test
    void firstReservationStartsTheBudgetEvenWhenTheAssemblerIsLate() {
        long start = Long.MAX_VALUE - 100;
        assertEquals(0L, CoordinatedRingWalAdapter.remainingLingerNanos(0, start, start, false));
        assertEquals(0L, CoordinatedRingWalAdapter.remainingLingerNanos(100, start, start + 150, false));
        assertEquals(750_000L, CoordinatedRingWalAdapter.remainingLingerNanos(1_000_000, start, start + 250_000, false));
        assertEquals(10L, CoordinatedRingWalAdapter.remainingLingerNanos(50, start, start + 40, true));
        assertEquals(50_000L, CoordinatedRingWalAdapter.remainingLingerNanos(1_000_000, start, start + 200_000, true));
        assertEquals(0L, CoordinatedRingWalAdapter.remainingLingerNanos(1_000_000, start, start + 250_000, true));
    }

    @Test
    void assemblerUsesTheRemainingNanosecondsOnEachWakeup() throws Exception {
        Condition changed = mock(Condition.class);
        long start = Long.MAX_VALUE - 100;
        assertTrue(CoordinatedRingWalAdapter.awaitLinger(changed, 1_000_000, start, start + 100_000, false));
        assertTrue(CoordinatedRingWalAdapter.awaitLinger(changed, 1_000_000, start, start + 100_000, true));
        assertTrue(CoordinatedRingWalAdapter.awaitLinger(changed, 1_000_000, start, start + 240_000, true));
        assertFalse(CoordinatedRingWalAdapter.awaitLinger(changed, 1_000_000, start, start + 250_000, true));
        verify(changed).awaitNanos(900_000L);
        verify(changed).awaitNanos(150_000L);
        verify(changed).awaitNanos(10_000L);
        verifyNoMoreInteractions(changed);
    }

    @Test
    void interruptedLingerPropagatesToTheAssembler() throws Exception {
        Condition changed = mock(Condition.class);
        when(changed.awaitNanos(100L)).thenThrow(new InterruptedException());
        assertThrows(InterruptedException.class, () ->
            CoordinatedRingWalAdapter.awaitLinger(changed, 100, 0, 0, true));
    }

    @Test
    void synchronousFollowerShortensAnExistingBlockWithoutPassingEarlierWrites() throws Exception {
        try (var wal = CoordinatedRingWalAdapter.createWithBankedCheckpoints(dir.resolve("follower"),
                 new FileChannelWalIoBackend(), 2L * BLOCK_BYTES, BLOCK_BYTES, LINGER_NANOS, 8, 2L * BLOCK_BYTES)) {
            var first = wal.submitBatch(List.of(WalRecord.data(1, 2, 0, 1, 0, 0, new byte[1])));
            first.reserved().get(1, TimeUnit.SECONDS);
            assertThrows(TimeoutException.class, () -> first.durable().get(100, TimeUnit.MILLISECONDS));
            try (var ignored = WalAppendContext.follower()) {
                var next = wal.submitBatch(List.of(WalRecord.data(1, 2, 1, 1, 0, 0, new byte[1])));
                var later = next.durable().get(5, TimeUnit.SECONDS).get(0);
                assertTrue(first.durable().get(1, TimeUnit.SECONDS).get(0).offset() < later.offset());
            }
            assertEquals(1, wal.blockStats().blocks());
            assertEquals(2, wal.blockStats().groups());
            var ordinary = wal.submitBatch(List.of(WalRecord.data(1, 2, 0, 1, 1, 1, new byte[1])));
            ordinary.reserved().get(1, TimeUnit.SECONDS);
            assertThrows(TimeoutException.class, () -> ordinary.durable().get(100, TimeUnit.MILLISECONDS));
        }
    }

    @Test
    void completedBytesExcludeCommitMarkersAndPadding() throws Exception {
        try (var wal = CoordinatedRingWalAdapter.createWithBankedCheckpoints(dir.resolve("bytes"),
                 new FileChannelWalIoBackend(), BLOCK_BYTES, BLOCK_BYTES, LINGER_NANOS, 2, BLOCK_BYTES)) {
            var first = wal.submitBatch(List.of(
                WalRecord.data(1, 2, 0, 1, 0, 0, new byte[100]),
                WalRecord.data(1, 2, 0, 1, 1, 1, new byte[200])));
            var second = wal.submitBatch(List.of(WalRecord.truncate(1, 2, 0, 1, 2)));
            var data = first.durable().get(5, TimeUnit.SECONDS);
            var truncate = second.durable().get(5, TimeUnit.SECONDS);
            long written = data.get(0).length() + data.get(1).length() + truncate.get(0).length();
            assertEquals(300 + 3 * WalRecordCodec.HEADER_BYTES, written);
            assertEquals(new WalBlockStats(1, 2, written, 2), wal.blockStats());
        }
    }

    @Test
    void durableOnlyAndTrackedAppendsShareCapacityAndRetryAfterRelease() throws Exception {
        int byteLimit = 4 * WalRecordCodec.HEADER_BYTES + 2;
        try (var wal = CoordinatedRingWalAdapter.createWithBankedCheckpoints(dir.resolve("shared-queue"),
                 new FileChannelWalIoBackend(), 4L * BLOCK_BYTES, BLOCK_BYTES, LINGER_NANOS, 2, byteLimit)) {
            var first = wal.appendBatch(List.of(WalRecord.data(1, 2, 0, 1, 0, 0, new byte[1])));
            var larger = List.of(WalRecord.data(1, 2, 1, 1, 0, 0, new byte[2]));
            var rejected = wal.submitBatch(larger);
            var error = assertThrows(ExecutionException.class, () -> rejected.reserved().get(1, TimeUnit.SECONDS));
            assertInstanceOf(WalCapacityExceededException.class, error.getCause());
            assertTrue(rejected.durable().isCompletedExceptionally());
            var denied = wal.appendBatch(larger);
            assertInstanceOf(WalCapacityExceededException.class,
                assertThrows(ExecutionException.class, () -> denied.get(1, TimeUnit.SECONDS)).getCause());
            assertFalse(first.isDone());

            var second = wal.submitBatch(List.of(WalRecord.data(1, 2, 0, 1, 1, 1, new byte[1])));
            second.reserved().get(1, TimeUnit.SECONDS);
            assertTrue(first.get(5, TimeUnit.SECONDS).get(0).offset() <
                second.durable().get(5, TimeUnit.SECONDS).get(0).offset());
            try (var ignored = WalAppendContext.follower()) {
                wal.appendBatch(larger).get(5, TimeUnit.SECONDS);
            }
            assertEquals(3, wal.blockStats().groups());
        }
    }

    @Test
    void admissionTimingCountsEachLockAcquisitionIncludingRejections() throws Exception {
        var wal = CoordinatedRingWalAdapter.createWithBankedCheckpoints(dir.resolve("count"),
            new FileChannelWalIoBackend(), 2L * BLOCK_BYTES, BLOCK_BYTES, LINGER_NANOS, 4,
            2 * WalRecordCodec.HEADER_BYTES + 1);
        var records = List.of(WalRecord.data(1, 2, 0, 1, 0, 0, new byte[1]));
        try (wal) {
            assertTrue(wal.appendBatch(List.of()).isCompletedExceptionally()); // Invalid before taking the lock.
            wal.submitBatch(records).reserved().get(1, TimeUnit.SECONDS);
            assertTrue(wal.appendBatch(records).isCompletedExceptionally()); // Queue full.
        }
        assertTrue(wal.submitBatch(records).reserved().isCompletedExceptionally()); // Closed.
        var gauges = new HashMap<String, Long>();
        wal.pipelineMetrics().forEachGauge((name, value) -> gauges.put(name, value.getAsLong()));
        assertEquals(3L, gauges.get("WalAdmissionLockWaitCount").longValue());
        assertEquals(1L, gauges.get("WalGroupAdmittedCount").longValue());
        assertEquals(3L, gauges.get("WalGroupRejectedCount").longValue());
    }

    @Test
    void failedReplacementWakesAssembler() throws Exception {
        try (var wal = CoordinatedRingWalAdapter.createWithBankedCheckpoints(dir.resolve("full"),
                 new FileChannelWalIoBackend(), BLOCK_BYTES, BLOCK_BYTES, LINGER_NANOS, 4, 2L * BLOCK_BYTES)) {
            var first = wal.submitBatch(List.of(WalRecord.data(1, 2, 0, 1, 0, 0, new byte[BLOCK_BYTES / 2])));
            first.reserved().get(1, TimeUnit.SECONDS);
            assertThrows(TimeoutException.class, () -> first.durable().get(100, TimeUnit.MILLISECONDS));

            // The first block must be sealed, but the ring has no space for a second block.
            var rejected = wal.submitBatch(List.of(WalRecord.data(1, 2, 0, 1, 1, 1, new byte[BLOCK_BYTES / 2])));
            var failure = assertThrows(ExecutionException.class, () -> rejected.reserved().get(1, TimeUnit.SECONDS));
            assertInstanceOf(WalCapacityExceededException.class, failure.getCause());
            assertTrue(rejected.durable().isCompletedExceptionally());
            first.durable().get(5, TimeUnit.SECONDS);
            assertEquals(1, wal.blockStats().groups());
        }
    }
}
