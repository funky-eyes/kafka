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
package org.apache.kafka.storage.internals.shared;

import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.apache.kafka.storage.internals.shared.kafka.KafkaRecordBatchAdapter;
import org.apache.kafka.storage.internals.shared.metadata.LocalRemoteObjectCheckpoint;
import org.apache.kafka.storage.internals.shared.metadata.OffsetRange;
import org.apache.kafka.storage.internals.shared.metadata.SharedObjectMetadata;
import org.apache.kafka.storage.internals.shared.metadata.SharedObjectRange;
import org.apache.kafka.storage.internals.shared.metadata.SharedPartitionId;
import org.apache.kafka.storage.internals.shared.object.SharedObjectPacker;
import org.apache.kafka.storage.internals.shared.wal.CoordinatedRingWalAdapter;
import org.apache.kafka.storage.internals.shared.wal.FileChannelWalIoBackend;
import org.apache.kafka.storage.internals.shared.wal.FileSharedWal;
import org.apache.kafka.storage.internals.shared.wal.SharedWal;
import org.apache.kafka.storage.internals.shared.wal.WalAppendContext;
import org.apache.kafka.storage.internals.shared.wal.WalAppendResult;
import org.apache.kafka.storage.internals.shared.wal.WalCorruptionException;
import org.apache.kafka.storage.internals.shared.wal.WalLocation;
import org.apache.kafka.storage.internals.shared.wal.WalRecord;
import org.apache.kafka.storage.internals.shared.wal.WalReplayConsumer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SharedStorageEngineTest {
    private static final SharedPartitionId PARTITION = new SharedPartitionId(1, 2, 0);

    @TempDir
    Path tempDir;

    @Test
    void restoredEngineTargetedAuthorityBarrierUsesOnlyCheckpointObjects() throws Exception {
        Path directory = tempDir.resolve("targeted-checkpoint-barrier");
        SharedObjectMetadata checkpointed = object(142L, 100L, 110L, 555L);
        LocalRemoteObjectCheckpoint checkpoint = new LocalRemoteObjectCheckpoint(directory);
        checkpoint.add(checkpointed);
        AtomicInteger queries = new AtomicInteger();

        try (SharedStorageEngine restored = new SharedStorageEngine(
            new FileSharedWal(directory, 1024 * 1024, 4096),
            new LocalRemoteObjectCheckpoint(directory)
        )) {
            restored.validateLocalCheckpointAgainstCommittedLookup(id -> {
                queries.incrementAndGet();
                assertEquals(checkpointed.objectId(), id);
                return Optional.of(checkpointed);
            });
            assertEquals(1, queries.get());
            IOException absent = assertThrows(
                IOException.class,
                () -> restored.validateLocalCheckpointAgainstCommittedLookup(id -> Optional.empty())
            );
            assertTrue(absent.getMessage().contains("not COMMITTED"));
            assertEquals(checkpointed.objectId(),
                restored.remoteIndex().find(PARTITION, 105L).orElseThrow().objectId());
        }

        try (SharedStorageEngine withoutCheckpoint = engine("targeted-without-checkpoint")) {
            withoutCheckpoint.validateLocalCheckpointAgainstCommittedLookup(id -> {
                throw new AssertionError("An absent checkpoint must not query cluster-wide metadata");
            });
        }
    }

    @Test
    void newLeaderShouldUploadOnlyCommittedRangesMissingFromRemoteStorage() throws Exception {
        SharedObjectMetadata firstRemoteObject;

        try (SharedStorageEngine oldLeader = engine("leader-a")) {
            append(oldLeader, 100, 109, 1);
            append(oldLeader, 110, 119, 2);
            append(oldLeader, 120, 129, 3); // leader-only tail, above HW

            List<SharedStorageEngine.UploadCandidate> beforeCrash = oldLeader.uploadCandidates(PARTITION, 100, 120);
            assertEquals(List.of(new OffsetRange(100, 110), new OffsetRange(110, 120)),
                beforeCrash.stream().map(SharedStorageEngine.UploadCandidate::offsets).toList());

            firstRemoteObject = object(10, 100, 110, 111);
            oldLeader.commitRemoteObject(firstRemoteObject);
            assertEquals(List.of(new OffsetRange(110, 120)),
                oldLeader.uploadCandidates(PARTITION, 100, 120).stream()
                    .map(SharedStorageEngine.UploadCandidate::offsets).toList());
        }

        // This broker had been a follower. The two batches below represent data durably replicated before the old leader died.
        try (SharedStorageEngine newLeader = engine("leader-b")) {
            append(newLeader, 100, 109, 1);
            append(newLeader, 110, 119, 2);
            newLeader.commitRemoteObject(firstRemoteObject); // metadata replay after failover

            List<SharedStorageEngine.UploadCandidate> recovery = newLeader.uploadCandidates(PARTITION, 100, 120);
            assertEquals(1, recovery.size());
            assertEquals(new OffsetRange(110, 120), recovery.get(0).offsets());
        }
    }

    @Test
    void shouldNeverRecoverLeaderOnlyAcksOneTailFromAnotherBroker() throws Exception {
        try (SharedStorageEngine followerThatBecomesLeader = engine("acks-one-follower")) {
            append(followerThatBecomesLeader, 100, 109, 1);

            // Old leader may have ACKed 110..129 with acks=1, but this replica never received them.
            // The new Kafka HW can only expose data this safe leader actually owns.
            List<SharedStorageEngine.UploadCandidate> candidates =
                followerThatBecomesLeader.uploadCandidates(PARTITION, 100, 110);

            assertEquals(1, candidates.size());
            assertEquals(new OffsetRange(100, 110), candidates.get(0).offsets());
            assertTrue(followerThatBecomesLeader.readLocal(PARTITION, 110).isEmpty());

            // The local WAL index is only an address hint. A CRC-valid
            // record from another topic, partition, epoch or Kafka range
            // must not be served or published as this partition's data.
            WalLocation indexed = followerThatBecomesLeader.localLocations(PARTITION, 100, 110).get(0);
            WalRecord valid = followerThatBecomesLeader.readLocal(PARTITION, 100).orElseThrow();
            SharedStorageEngine.requireLocalDataIdentity(PARTITION, indexed, valid);
            assertEquals(1, followerThatBecomesLeader.readLocalBatches(
                PARTITION, 100, 1024, true).records().size());
            assertEquals(1, followerThatBecomesLeader.readUploadCandidates(candidates).size());

            // UploadCandidate is public. It must not upload a correct WAL
            // DATA record under a forged shorter Kafka offset interval.
            SharedStorageEngine.UploadCandidate candidate = candidates.get(0);
            assertThrows(WalCorruptionException.class, () ->
                followerThatBecomesLeader.readUploadCandidates(List.of(
                    new SharedStorageEngine.UploadCandidate(
                        PARTITION, new OffsetRange(101, 110), candidate.location()))));
            assertThrows(WalCorruptionException.class, () ->
                followerThatBecomesLeader.readUploadCandidates(List.of(
                    new SharedStorageEngine.UploadCandidate(
                        PARTITION, new OffsetRange(100, 109), candidate.location()))));
            assertThrows(WalCorruptionException.class, () ->
                followerThatBecomesLeader.readUploadCandidates(List.of(
                    new SharedStorageEngine.UploadCandidate(null, candidate.offsets(), candidate.location()))));

            assertThrows(WalCorruptionException.class, () ->
                SharedStorageEngine.requireLocalDataIdentity(
                    new SharedPartitionId(9, 2, 0), indexed, valid));
            assertThrows(WalCorruptionException.class, () ->
                SharedStorageEngine.requireLocalDataIdentity(
                    new SharedPartitionId(1, 9, 0), indexed, valid));
            assertThrows(WalCorruptionException.class, () ->
                SharedStorageEngine.requireLocalDataIdentity(
                    new SharedPartitionId(1, 2, 1), indexed, valid));
            assertThrows(WalCorruptionException.class, () ->
                SharedStorageEngine.requireLocalDataIdentity(PARTITION, indexed,
                    WalRecord.data(1, 2, 0, 4, 100, 109, new byte[]{1})));
            assertThrows(WalCorruptionException.class, () ->
                SharedStorageEngine.requireLocalDataIdentity(PARTITION, indexed,
                    WalRecord.data(1, 2, 0, 3, 101, 109, new byte[]{1})));
            assertThrows(WalCorruptionException.class, () ->
                SharedStorageEngine.requireLocalDataIdentity(PARTITION, indexed,
                    WalRecord.data(1, 2, 0, 3, 100, 109, new byte[]{1, 2})));
            assertThrows(WalCorruptionException.class, () ->
                SharedStorageEngine.requireLocalDataIdentity(PARTITION, indexed,
                    WalRecord.truncate(1, 2, 0, 4, 100)));

            // This mandatory regression must also reject a candidate
            // selected before its indexed WAL location was truncated.
            followerThatBecomesLeader.truncate(PARTITION, 4, 100).get(10, TimeUnit.SECONDS);
            assertThrows(WalCorruptionException.class, () ->
                followerThatBecomesLeader.readUploadCandidates(candidates));
        }
    }

    @Test
    void truncatedOldEpochTailMustNotBecomeUploadable() throws Exception {
        try (SharedStorageEngine engine = engine("truncate")) {
            append(engine, 100, 109, 1);
            append(engine, 110, 119, 2);
            List<SharedStorageEngine.UploadCandidate> beforeTruncate =
                engine.uploadCandidates(PARTITION, 100, 120);
            assertEquals(2, beforeTruncate.size());
            SharedStorageEngine.UploadCandidate staleTail = beforeTruncate.get(1);

            engine.truncate(PARTITION, 4, 110).get(10, TimeUnit.SECONDS);

            assertEquals(List.of(new OffsetRange(100, 110)),
                engine.uploadCandidates(PARTITION, 100, 120).stream()
                    .map(SharedStorageEngine.UploadCandidate::offsets).toList());
            assertTrue(engine.readLocal(PARTITION, 110).isEmpty());
            assertThrows(WalCorruptionException.class, () ->
                engine.readUploadCandidates(List.of(staleTail)),
                "a truncated WAL location must never be uploaded");

            // Reusing the same Kafka range under a newer leader epoch does
            // not reauthorize a candidate from the superseded WAL address.
            engine.appendData(PARTITION, 5, 110, 119, ByteBuffer.wrap(new byte[]{7}))
                .get(10, TimeUnit.SECONDS);
            assertThrows(WalCorruptionException.class, () ->
                engine.readUploadCandidates(List.of(staleTail)));
            List<SharedStorageEngine.UploadCandidate> current =
                engine.uploadCandidates(PARTITION, 100, 120);
            assertEquals(2, current.size());
            assertEquals(1, engine.readUploadCandidates(List.of(current.get(1))).size());
        }
    }

    @Test
    void uploadCandidateCursorStreamsCurrentMissingRanges() throws Exception {
        try (SharedStorageEngine engine = engine("candidate-cursor")) {
            append(engine, 100, 109, 1);
            append(engine, 110, 119, 2);
            append(engine, 120, 129, 3);
            engine.commitRemoteObject(object(10, 100, 110, 111));

            SharedStorageEngine.UploadCandidateCursor cursor =
                engine.uploadCandidateCursor(PARTITION, 105, 130);

            SharedStorageEngine.UploadCandidate second = cursor.next().orElseThrow();
            assertEquals(new OffsetRange(110, 120), second.offsets());
            assertTrue(engine.isUploadCandidateCurrent(second, 105, 130));

            SharedStorageEngine.UploadCandidate third = cursor.next().orElseThrow();
            assertEquals(new OffsetRange(120, 130), third.offsets());
            assertTrue(cursor.next().isEmpty());

            engine.commitRemoteObject(object(11, 110, 120, 222));
            assertFalse(engine.isUploadCandidateCurrent(second, 105, 130),
                "authoritative remote coverage must invalidate failed-candidate evidence");
            assertTrue(engine.isUploadCandidateCurrent(third, 105, 130));
        }
    }

    @Test
    void uploadCandidateCursorKeepsGapsAndBatchesCrossingRemoteCoverage() throws Exception {
        try (SharedStorageEngine engine = engine("upload-candidate-coverage-seek")) {
            for (int offset = 100; offset < 170; offset += 10) {
                append(engine, offset, offset + 9, offset);
            }
            engine.commitRemoteObject(object(10, 100, 125, 111));
            engine.commitRemoteObject(object(11, 140, 160, 222));

            assertEquals(List.of(new OffsetRange(120, 130), new OffsetRange(130, 140)),
                engine.uploadCandidates(PARTITION, 105, 165).stream()
                    .map(SharedStorageEngine.UploadCandidate::offsets).toList());
            assertEquals(List.of(new OffsetRange(120, 130), new OffsetRange(130, 140), new OffsetRange(160, 170)),
                engine.uploadCandidates(PARTITION, 105, 170).stream()
                    .map(SharedStorageEngine.UploadCandidate::offsets).toList());
            assertTrue(engine.uploadCandidates(PARTITION, 145, 160).isEmpty());
        }
    }

    @Test
    void committedRemoteObjectsShouldCheckpointOffCallbackAndRestoreBeforeWalReplay() throws Exception {
        Path directory = tempDir.resolve("remote-checkpoint-engine");
        SharedObjectMetadata first = object(10, 100, 110, 111);
        SharedObjectMetadata physicalDuplicate = object(12, 100, 110, 111);
        SharedObjectMetadata second = object(11, 110, 120, 222);

        LocalRemoteObjectCheckpoint checkpoint = new LocalRemoteObjectCheckpoint(directory);
        try (SharedStorageEngine engine = new SharedStorageEngine(
            new FileSharedWal(directory, 1024 * 1024, 4096),
            checkpoint
        )) {
            engine.commitRemoteObject(first);
            engine.commitRemoteObject(first);
            engine.commitRemoteObject(physicalDuplicate);
            engine.commitRemoteObject(second);

            assertTrue(engine.remoteIndex().coverage(PARTITION).covers(new OffsetRange(100, 120)),
                "metadata callback must publish authoritative remote coverage immediately");
            assertEquals(10L, engine.remoteIndex().find(PARTITION, 105).orElseThrow().objectId(),
                "an equivalent physical duplicate must keep the first published remote reference");
            assertEquals(2, engine.pendingRemoteCheckpointCount(),
                "duplicate COMMIT publication must not enqueue duplicate local checkpoint work");
            assertTrue(new LocalRemoteObjectCheckpoint(directory).references().isEmpty(),
                "queued COMMITs must not be mistaken for durable local checkpoint state");

            assertEquals(2, engine.checkpointCommittedRemoteObjects());
            assertEquals(0, engine.pendingRemoteCheckpointCount());
            assertEquals(0, engine.checkpointCommittedRemoteObjects());
        }

        LocalRemoteObjectCheckpoint reopenedCheckpoint = new LocalRemoteObjectCheckpoint(directory);
        assertEquals(2, reopenedCheckpoint.references().size());
        try (SharedStorageEngine restarted = new SharedStorageEngine(
            new FileSharedWal(directory, 1024 * 1024, 4096),
            reopenedCheckpoint
        )) {
            assertTrue(restarted.remoteIndex().coverage(PARTITION).covers(new OffsetRange(100, 120)),
                "cold remote ranges must be restored before live Kafka metadata replay");
            assertEquals(10L, restarted.remoteIndex().find(PARTITION, 105).orElseThrow().objectId());
            assertEquals(11L, restarted.remoteIndex().find(PARTITION, 115).orElseThrow().objectId());
        }
    }

    @Test
    void restoredEngineRefusesUnverifiedLocalCheckpointAfterMetadataReplay() throws Exception {
        Path directory = tempDir.resolve("checkpoint-authority-barrier");
        SharedObjectMetadata checkpointed = object(42L, 100L, 110L, 555L);
        LocalRemoteObjectCheckpoint checkpoint = new LocalRemoteObjectCheckpoint(directory);
        checkpoint.add(checkpointed);

        try (SharedStorageEngine restored = new SharedStorageEngine(
            new FileSharedWal(directory, 1024 * 1024, 4096),
            new LocalRemoteObjectCheckpoint(directory)
        )) {
            assertEquals(42L, restored.remoteIndex().find(PARTITION, 105L).orElseThrow().objectId());
            assertThrows(
                IOException.class,
                () -> restored.validateLocalCheckpointAgainstCommittedInventory(List.of())
            );
            restored.validateLocalCheckpointAgainstCommittedInventory(List.of(checkpointed));
            assertEquals(42L, restored.remoteIndex().find(PARTITION, 105L).orElseThrow().objectId());
        }
    }

    @Test
    void concurrentDuplicateRemotePublicationQueuesCheckpointOnce() throws Exception {
        Path directory = tempDir.resolve("concurrent-remote-checkpoint-engine");
        SharedObjectMetadata committed = object(20, 200, 210, 333);
        LocalRemoteObjectCheckpoint checkpoint = new LocalRemoteObjectCheckpoint(directory);

        try (SharedStorageEngine engine = new SharedStorageEngine(
            new FileSharedWal(directory, 1024 * 1024, 4096),
            checkpoint
        )) {
            int publishers = 16;
            CountDownLatch ready = new CountDownLatch(publishers);
            CountDownLatch start = new CountDownLatch(1);
            ExecutorService executor = Executors.newFixedThreadPool(publishers);
            try {
                List<Future<Object>> publications = java.util.stream.IntStream.range(0, publishers)
                    .mapToObj(ignored -> executor.submit(() -> {
                        ready.countDown();
                        assertTrue(start.await(10, TimeUnit.SECONDS));
                        engine.commitRemoteObject(committed);
                        return null;
                    }))
                    .toList();
                assertTrue(ready.await(10, TimeUnit.SECONDS));
                start.countDown();
                for (Future<?> publication : publications) {
                    publication.get(10, TimeUnit.SECONDS);
                }
            } finally {
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            }

            assertEquals(1, engine.pendingRemoteCheckpointCount(),
                "concurrent duplicate COMMIT publication must enqueue exactly one checkpoint update");
            assertEquals(1, engine.checkpointCommittedRemoteObjects());
            assertEquals(0, engine.pendingRemoteCheckpointCount());
        }

        assertEquals(1, new LocalRemoteObjectCheckpoint(directory).references().size(),
            "concurrent duplicate publication must persist one logical remote reference");
    }

    @Test
    void engineWithoutLocalCheckpointShouldKeepExistingBehavior() throws Exception {
        try (SharedStorageEngine engine = engine("no-checkpoint")) {
            engine.commitRemoteObject(object(10, 100, 110, 111));
            assertEquals(0, engine.checkpointCommittedRemoteObjects());
            assertTrue(engine.remoteIndex().coverage(PARTITION).covers(new OffsetRange(100, 110)));
        }
    }

    @Test
    void streamingUploadSharesConfirmedBodiesAndReadsOnlyEvictedBatchesFromWal() throws Exception {
        Path path = tempDir.resolve("upload-buffer");
        var backend = new ReadMutationWal(new FileSharedWal(path, 1024 * 1024, 4096));
        try (var engine = new SharedStorageEngine(backend, null, 0, 193)) {
            CompletableFuture<Void> confirmation = new CompletableFuture<>();
            backend.nextAppendGate = confirmation;
            var first = engine.appendOwnedBatchGroup(PARTITION, List.of(
                new SharedStorageEngine.OwnedDataBatch(3, 100, 109, ByteBuffer.wrap(new byte[]{1}))));
            assertTrue(engine.uploadCandidates(PARTITION, 100, 110).isEmpty());
            assertEquals(0, engine.localCacheBytes());
            confirmation.complete(null);
            first.get(10, TimeUnit.SECONDS);
            var packer = new SharedObjectPacker();
            var selected = engine.uploadCandidates(PARTITION, 100, 110);

            packer.pack(200, selected, engine);
            assertSame(backend.lastAppended.get(0), engine.readLocal(PARTITION, 100).orElseThrow());
            assertEquals(0, backend.reads);
            assertEquals(1, engine.uploadBufferHitCount());

            backend.failCachedRead = true;
            assertThrows(IOException.class, () -> packer.pack(201, selected, engine));
            backend.failCachedRead = false;
            engine.appendOwnedBatchGroup(PARTITION, List.of(
                new SharedStorageEngine.OwnedDataBatch(3, 110, 119, ByteBuffer.wrap(new byte[]{2}))))
                .get(10, TimeUnit.SECONDS);
            assertEquals(193, engine.localCacheBytes());
            var both = engine.uploadCandidates(PARTITION, 100, 120);
            var bodies = engine.readUploadBlock(both);
            assertEquals(1, bodies.get(0).payload().get());
            assertEquals(2, bodies.get(1).payload().get());
            packer.pack(202, both, engine);
            assertEquals(2, backend.reads, "cold upload misses do not reenter the confirmed buffer");
            assertEquals(3, engine.uploadBufferHitCount());
            assertEquals(2, engine.uploadWalBatchCount());

            engine.truncate(PARTITION, 4, 110).get(10, TimeUnit.SECONDS);
            assertThrows(WalCorruptionException.class, () -> engine.readUploadBlock(both));
        }
        var recovery = new ReadMutationWal(new FileSharedWal(path, 1024 * 1024, 4096));
        try (var engine = new SharedStorageEngine(recovery, null, 0, 193)) {
            assertEquals(0, engine.localCacheBytes(), "durable records recovered from disk start cold");
            var selected = engine.uploadCandidates(PARTITION, 100, 110);
            assertEquals(1, engine.readUploadBlock(selected).get(0).payload().get());
            assertEquals(1, engine.uploadWalBatchCount());
        }
    }

    @Test
    void captureFollowerRoleBeforeWalCompletionAndKeepDeclinedWritesOutOfBothCaches() throws Exception {
        var backend = new ReadMutationWal(new FileSharedWal(tempDir.resolve("role-buffer"), 1024 * 1024, 4096));
        try (var engine = new SharedStorageEngine(backend, null, 2048, 4 * 193)) {
            var preferred = new SharedStorageEngine.OwnedDataBatch(3, 0, 0, ByteBuffer.wrap(new byte[] {1}));
            engine.appendOwnedBatchGroup(PARTITION, List.of(preferred)).get(10, TimeUnit.SECONDS);
            var gate = new CompletableFuture<Void>();
            backend.nextAppendGate = gate;
            CompletableFuture<List<WalLocation>> pending;
            try (var ignored = WalAppendContext.follower()) {
                pending = engine.appendOwnedBatchGroup(PARTITION, List.of(
                    new SharedStorageEngine.OwnedDataBatch(3, 1, 1, ByteBuffer.wrap(new byte[] {2})),
                    new SharedStorageEngine.OwnedDataBatch(3, 2, 2, ByteBuffer.wrap(new byte[580])),
                    new SharedStorageEngine.OwnedDataBatch(3, 3, 3, ByteBuffer.wrap(new byte[] {3, 4}).limit(1))));
            }
            assertFalse(WalAppendContext.isFollower());
            assertEquals(0, engine.confirmedResidentBytes(true));
            gate.complete(null);
            pending.get(10, TimeUnit.SECONDS);
            assertEquals(193, engine.confirmedResidentBytes(true));
            assertEquals(193, engine.confirmedResidentBytes(false));
            assertEquals(386, engine.localCacheBytes(), "declined writes must not spill into the secondary cache");
            var bodies = engine.readUploadBlock(engine.uploadCandidates(PARTITION, 0, 4));
            assertEquals(4, bodies.size());
            assertEquals(1, bodies.get(0).payload().get());
            assertEquals(2, bodies.get(1).payload().get());
            assertEquals(580, bodies.get(2).payload().remaining());
            assertEquals(3, bodies.get(3).payload().get());
            assertEquals(2, engine.uploadBufferHitCount());
            assertEquals(2, engine.uploadWalBatchCount());
        }
    }

    @Test
    void durableRingHeadReleasesOnlyTheReclaimedConfirmedBodies() throws Exception {
        Path path = tempDir.resolve("upload-buffer-ring");
        var checkpoint = new LocalRemoteObjectCheckpoint(tempDir.resolve("upload-buffer-remote"));
        try (var backend = new FileChannelWalIoBackend();
             var engine = new SharedStorageEngine(CoordinatedRingWalAdapter.createWithBankedCheckpoints(
                 path, backend, 16 * 4096L, 4096, 0, 16, 16 * 4096L), checkpoint)) {
            for (int offset = 0; offset < 2; offset++) {
                engine.appendOwnedBatchGroup(PARTITION, List.of(
                    new SharedStorageEngine.OwnedDataBatch(3, offset, offset, ByteBuffer.wrap(new byte[]{(byte) offset}))))
                    .get(10, TimeUnit.SECONDS);
            }
            var first = engine.uploadCandidates(PARTITION, 0, 1);
            var packed = new SharedObjectPacker().pack(204, first, engine);
            assertEquals(386, engine.localCacheBytes());
            engine.commitRemoteObject(packed.metadata());
            assertTrue(engine.reclaimCheckpointedWal() > 0);
            assertEquals(193, engine.localCacheBytes());
            assertThrows(WalCorruptionException.class, () -> engine.readUploadBlock(first));

            var second = engine.uploadCandidates(PARTITION, 1, 2);
            assertEquals(1, engine.readUploadBlock(second).get(0).payload().get());
            assertEquals(2, engine.uploadBufferHitCount());
            assertEquals(0, engine.uploadWalBatchCount());
        }
    }

    @Test
    void cachedLocalBatchesAreSharedWithUploadAndEvictedWithinBound() throws Exception {
        ReadMutationWal backend = new ReadMutationWal(
            new FileSharedWal(tempDir.resolve("cached-local"), 1024 * 1024, 4096));
        // One one-byte batch plus its accounting overhead fits.
        try (SharedStorageEngine engine = new SharedStorageEngine(backend, null, 129)) {
            append(engine, 100, 109, 1);
            append(engine, 110, 119, 2);
            List<SharedStorageEngine.UploadCandidate> candidates = engine.uploadCandidates(PARTITION, 100, 120);
            assertEquals(1, engine.readLocal(PARTITION, 100).orElseThrow().payload().get());
            assertEquals(1, backend.reads);
            assertEquals(1, engine.readUploadCandidates(List.of(candidates.get(0))).get(0).payload().get());
            assertEquals(1, engine.readLocalBatches(PARTITION, 100, 1, true).records().size());
            assertEquals(1, backend.reads, "fetch and upload reuse the same validated batch");
            backend.failCachedRead = true;
            assertThrows(IOException.class, () -> engine.readLocal(PARTITION, 100));
            assertThrows(IOException.class, () -> engine.readUploadCandidates(List.of(candidates.get(0))));
            backend.failCachedRead = false;

            assertEquals(2, engine.readLocal(PARTITION, 110).orElseThrow().payload().get());
            assertEquals(1, engine.readLocal(PARTITION, 100).orElseThrow().payload().get());
            assertEquals(3, backend.reads, "the older entry was evicted");

            engine.truncate(PARTITION, 4, 100).get(10, TimeUnit.SECONDS);
            assertThrows(WalCorruptionException.class, () -> engine.readUploadCandidates(candidates));
            engine.appendData(PARTITION, 5, 100, 109, ByteBuffer.wrap(new byte[]{9}))
                .get(10, TimeUnit.SECONDS);
            assertEquals(9, engine.readLocal(PARTITION, 100).orElseThrow().payload().get());
            assertEquals(4, backend.reads, "a new WAL location cannot reuse the truncated batch");
        }
    }

    @Test
    void confirmedOwnedBatchSeedsFetchAndUploadCacheOnlyAfterDurability() throws Exception {
        ReadMutationWal backend = new ReadMutationWal(
            new FileSharedWal(tempDir.resolve("confirmed-owned-cache"), 1024 * 1024, 4096));
        try (SharedStorageEngine engine = new SharedStorageEngine(backend, null, 258)) {
            CompletableFuture<Void> confirmation = new CompletableFuture<>();
            backend.nextAppendGate = confirmation;
            var append = engine.appendOwnedBatchGroup(PARTITION, List.of(
                new SharedStorageEngine.OwnedDataBatch(3, 100, 109, ByteBuffer.wrap(new byte[]{1}))));
            assertFalse(append.isDone());
            assertTrue(engine.readLocal(PARTITION, 100).isEmpty());
            assertEquals(0, engine.localCacheBytes());

            confirmation.complete(null);
            append.get(10, TimeUnit.SECONDS);
            assertEquals(1, engine.readLocal(PARTITION, 100).orElseThrow().payload().get());
            var candidate = engine.uploadCandidates(PARTITION, 100, 110).get(0);
            assertEquals(1, engine.readUploadCandidates(List.of(candidate)).get(0).payload().get());
            assertEquals(0, backend.reads, "fetch and upload should reuse the confirmed owned batch");

            backend.failCachedRead = true;
            assertThrows(IOException.class, () -> engine.readLocal(PARTITION, 100));
            backend.failCachedRead = false;
            engine.truncate(PARTITION, 4, 100).get(10, TimeUnit.SECONDS);
            assertThrows(WalCorruptionException.class, () -> engine.readUploadCandidates(List.of(candidate)));
            engine.appendOwnedBatchGroup(PARTITION, List.of(
                new SharedStorageEngine.OwnedDataBatch(5, 100, 109, ByteBuffer.wrap(new byte[]{9}))))
                .get(10, TimeUnit.SECONDS);
            assertEquals(9, engine.readLocal(PARTITION, 100).orElseThrow().payload().get());
            assertEquals(0, backend.reads, "a replacement must use its new WAL location");
            assertTrue(engine.localCacheBytes() <= 258);
        }
    }

    @Test
    void cacheReusesExactOwnedStorageButCopiesSlicesOfLargerArrays() throws Exception {
        ReadMutationWal backend = new ReadMutationWal(
            new FileSharedWal(tempDir.resolve("owned-cache-storage"), 1024 * 1024, 4096));
        try (SharedStorageEngine engine = new SharedStorageEngine(backend, null, 258)) {
            CompletableFuture<Void> confirmation = new CompletableFuture<>();
            backend.nextAppendGate = confirmation;
            var groups = new ArrayList<>(List.of(
                new SharedStorageEngine.OwnedDataBatch(3, 100, 109, ByteBuffer.wrap(new byte[] {1}))));
            var append = engine.appendOwnedBatchGroup(PARTITION, groups);
            WalRecord exact = backend.lastAppended.get(0);
            groups.clear();
            confirmation.complete(null);
            append.get(10, TimeUnit.SECONDS);
            assertSame(exact, engine.readLocal(PARTITION, 100).orElseThrow());
            assertEquals(129, engine.localCacheBytes());

            ByteBuffer large = ByteBuffer.allocate(8192);
            large.put((byte) 2).flip();
            engine.appendOwnedBatchGroup(PARTITION, List.of(
                new SharedStorageEngine.OwnedDataBatch(3, 110, 119, large.slice())))
                .get(10, TimeUnit.SECONDS);
            WalRecord sliced = backend.lastAppended.get(0);
            WalRecord cached = engine.readLocal(PARTITION, 110).orElseThrow();
            assertNotSame(sliced, cached, "a small slice must not retain an unaccounted large array");
            assertEquals(2, cached.payload().get());
            assertEquals(258, engine.localCacheBytes());
            assertEquals(0, backend.reads);
        }
    }

    @Test
    void serializedKafkaBatchTransfersItsOwnedStorageToConfirmedCache() throws Exception {
        ReadMutationWal backend = new ReadMutationWal(
            new FileSharedWal(tempDir.resolve("kafka-owned-cache-storage"), 1024 * 1024, 4096));
        try (SharedStorageEngine engine = new SharedStorageEngine(backend, null, 4096)) {
            MemoryRecords records = MemoryRecords.withRecords(100, Compression.NONE, 3,
                new SimpleRecord(10, new byte[] {1, 2, 3}));
            var groups = KafkaRecordBatchAdapter.toOwnedDataBatches(records);
            engine.appendOwnedBatchGroup(PARTITION, groups).get(10, TimeUnit.SECONDS);
            WalRecord cached = engine.readLocal(PARTITION, 100).orElseThrow();
            assertSame(backend.lastAppended.get(0), cached);
            assertEquals(groups.get(0).bytes(), cached.payload());
            assertEquals(0, backend.reads);
        }
    }

    @Test
    void lateCompletionCannotRepopulateCacheAfterClose() throws Exception {
        ReadMutationWal backend = new ReadMutationWal(
            new FileSharedWal(tempDir.resolve("late-confirmed-cache"), 1024 * 1024, 4096));
        SharedStorageEngine engine = new SharedStorageEngine(backend, null, 129);
        CompletableFuture<Void> confirmation = new CompletableFuture<>();
        backend.nextAppendGate = confirmation;
        var append = engine.appendOwnedBatchGroup(PARTITION, List.of(
            new SharedStorageEngine.OwnedDataBatch(3, 100, 109, ByteBuffer.wrap(new byte[]{1}))));
        engine.close();
        confirmation.complete(null);
        append.get(10, TimeUnit.SECONDS);
        assertEquals(0, engine.localCacheBytes(), "a completion from before close must not resurrect entries");
    }

    @Test
    void failedOwnedAppendDoesNotPublishCacheOrIndex() throws Exception {
        ReadMutationWal backend = new ReadMutationWal(
            new FileSharedWal(tempDir.resolve("failed-owned-cache"), 1024 * 1024, 4096));
        try (SharedStorageEngine engine = new SharedStorageEngine(backend, null, 129)) {
            CompletableFuture<Void> confirmation = new CompletableFuture<>();
            backend.nextAppendGate = confirmation;
            var append = engine.appendOwnedBatchGroup(PARTITION, List.of(
                new SharedStorageEngine.OwnedDataBatch(3, 100, 109, ByteBuffer.wrap(new byte[]{1}))));
            confirmation.completeExceptionally(new IOException("injected failure"));
            assertThrows(java.util.concurrent.CompletionException.class, append::join);
            assertTrue(engine.readLocal(PARTITION, 100).isEmpty());
            assertEquals(0, engine.localCacheBytes());
        }
    }

    @Test
    void concurrentTruncateDuringLocalReadCannotReturnStaleWalBatch() throws Exception {
        ReadMutationWal backend = new ReadMutationWal(
            new FileSharedWal(tempDir.resolve("read-race"), 1024 * 1024, 4096));
        // Exercise backend-read races explicitly, including after an earlier read.
        try (SharedStorageEngine engine = new SharedStorageEngine(backend, null, 0)) {
            append(engine, 100, 109, 1);
            assertEquals(100L, engine.readLocal(PARTITION, 100).orElseThrow().firstOffset());
            assertEquals(1, engine.readLocalBatches(PARTITION, 100, 1024, true).records().size());

            // Backend returns a CRC-valid old record after another durable
            // TRUNCATE already removed it from the current partition index.
            backend.afterNextRead(() -> engine.truncate(PARTITION, 4, 100).join());
            assertThrows(WalCorruptionException.class, () -> engine.readLocal(PARTITION, 100));
            assertTrue(engine.readLocal(PARTITION, 100).isEmpty());

            // A new WAL generation at the exact same Kafka offset must not
            // make a concurrently truncated batch from the old read valid.
            engine.appendData(PARTITION, 5, 100, 109, ByteBuffer.wrap(new byte[]{2}))
                .get(10, TimeUnit.SECONDS);
            assertEquals(1, engine.readLocalBatches(PARTITION, 100, 1024, true).records().size());
            backend.afterNextRead(() -> engine.truncate(PARTITION, 6, 100).join());
            assertThrows(WalCorruptionException.class, () ->
                engine.readLocalBatches(PARTITION, 100, 1024, true));
            assertTrue(engine.readLocal(PARTITION, 100).isEmpty());

            engine.appendData(PARTITION, 7, 100, 109, ByteBuffer.wrap(new byte[]{3}))
                .get(10, TimeUnit.SECONDS);
            backend.afterNextRead(() -> engine.truncate(PARTITION, 8, 100).join());
            assertThrows(WalCorruptionException.class, () -> engine.readBatches(PARTITION, 100, 1024, true));
            assertTrue(engine.readLocal(PARTITION, 100).isEmpty());
        }
    }

    @Test
    void confirmedTailHonorsReadBudgetAndBackendFence() throws Exception {
        var wal = new ReadMutationWal(new FileSharedWal(tempDir.resolve("hot-tail"), 1024 * 1024, 4096));
        try (var engine = new SharedStorageEngine(wal, null, 0, 4096)) {
            engine.appendOwnedBatchGroup(PARTITION, List.of(
                new SharedStorageEngine.OwnedDataBatch(3, 100, 109, ByteBuffer.wrap(new byte[]{1, 2})),
                new SharedStorageEngine.OwnedDataBatch(3, 110, 119, ByteBuffer.wrap(new byte[]{3}))))
                .get(10, TimeUnit.SECONDS);

            var incomplete = engine.readBatches(PARTITION, 105, 1, false);
            assertTrue(incomplete.firstBatchIncomplete());
            assertTrue(incomplete.batches().isEmpty());
            var single = engine.readBatches(PARTITION, 105, 1, true);
            assertEquals(100, single.firstBatchOffset());
            assertEquals(2, single.sizeInBytes());
            assertTrue(single.reusableSingleBatch());
            assertTrue(single.batches().get(0).isReadOnly());
            single.batches().get(0).get();
            var both = engine.readBatches(PARTITION, 100, 3, false);
            assertEquals(List.of(ByteBuffer.wrap(new byte[]{1, 2}), ByteBuffer.wrap(new byte[]{3})), both.batches());
            assertFalse(both.reusableSingleBatch());
            assertEquals(3, engine.localCacheHitCount());
            assertEquals(0, wal.reads);
            wal.failCachedRead = true;
            assertThrows(IOException.class, () -> engine.readBatches(PARTITION, 100, 3, false));
            wal.failCachedRead = false;
            wal.onNextValidation = () -> engine.truncate(PARTITION, 4, 110).join();
            assertThrows(WalCorruptionException.class, () -> engine.readBatches(PARTITION, 100, 3, false));
            assertTrue(engine.readBatches(PARTITION, 110, 3, false).batches().isEmpty());
        }
    }

    @Test
    void confirmedReadRejectsAnAddressReplacedDuringBackendValidation() throws Exception {
        var wal = new ReadMutationWal(new FileSharedWal(tempDir.resolve("rewritten-tail"), 1024 * 1024, 4096));
        try (var engine = new SharedStorageEngine(wal, null, 0, 4096)) {
            engine.appendOwnedBatchGroup(PARTITION, List.of(
                new SharedStorageEngine.OwnedDataBatch(3, 100, 109, ByteBuffer.wrap(new byte[]{1}))))
                .get(10, TimeUnit.SECONDS);
            var stale = engine.uploadCandidates(PARTITION, 100, 110);
            wal.onNextValidation = () -> {
                engine.truncate(PARTITION, 3, 100).join();
                engine.appendOwnedBatchGroup(PARTITION, List.of(
                    new SharedStorageEngine.OwnedDataBatch(3, 100, 109, ByteBuffer.wrap(new byte[]{2})))).join();
            };

            assertThrows(WalCorruptionException.class, () -> engine.readBatches(PARTITION, 105, 1, false));
            assertFalse(engine.isUploadCandidateCurrent(stale.get(0), 100, 110));
            assertThrows(WalCorruptionException.class, () -> engine.readUploadCandidates(stale));
            assertThrows(WalCorruptionException.class, () -> engine.readUploadBlock(stale));
            assertEquals(2, engine.readLocal(PARTITION, 105).orElseThrow().payload().get());
            assertEquals(2, engine.readLocalBatches(PARTITION, 105, 1, false).records().get(0).payload().get());
        }
    }

    @Test
    void mixedUploadRechecksEachTopicAndPartitionAtTheSameKafkaOffset() throws Exception {
        var wal = new ReadMutationWal(new FileSharedWal(tempDir.resolve("mixed-addresses"), 1024 * 1024, 4096));
        try (var engine = new SharedStorageEngine(wal, null, 0, 4096)) {
            var partitions = List.of(PARTITION, new SharedPartitionId(1, 2, 1),
                new SharedPartitionId(1, 3, 1), new SharedPartitionId(2, 3, 1));
            var candidates = new ArrayList<SharedStorageEngine.UploadCandidate>();
            for (int i = 0; i < partitions.size(); i++) {
                SharedPartitionId partition = partitions.get(i);
                engine.appendOwnedBatchGroup(partition, List.of(
                    new SharedStorageEngine.OwnedDataBatch(3, 100, 109, ByteBuffer.wrap(new byte[]{(byte) i}))))
                    .get(10, TimeUnit.SECONDS);
                candidates.addAll(engine.uploadCandidates(partition, 100, 110));
            }
            var block = engine.readUploadBlock(candidates);
            var records = engine.readUploadCandidates(candidates);
            assertEquals(partitions.size(), block.size());
            for (int i = 0; i < partitions.size(); i++) {
                assertEquals(i, block.get(i).payload().get());
                assertEquals(i, records.get(i).payload().get());
            }

            var shortened = new SharedStorageEngine.UploadCandidate(
                PARTITION, new OffsetRange(101, 110), candidates.get(0).location());
            assertThrows(WalCorruptionException.class, () -> engine.readUploadBlock(List.of(shortened)));
            wal.onNextValidation = () -> engine.truncate(partitions.get(1), 4, 100).join();
            assertThrows(WalCorruptionException.class, () -> engine.readUploadBlock(candidates));
        }
    }

    @Test
    void incompleteConfirmedTailFallsBackWithoutDoubleCountingHits() throws Exception {
        var wal = new ReadMutationWal(new FileSharedWal(tempDir.resolve("partial-tail"), 1024 * 1024, 4096));
        try (var engine = new SharedStorageEngine(wal, null, 0, 4096)) {
            engine.appendOwnedBatchGroup(PARTITION, List.of(
                new SharedStorageEngine.OwnedDataBatch(3, 100, 109, ByteBuffer.wrap(new byte[]{1}))))
                .get(10, TimeUnit.SECONDS);
            append(engine, 110, 119, 2);
            engine.appendOwnedBatchGroup(PARTITION, List.of(
                new SharedStorageEngine.OwnedDataBatch(3, 130, 139, ByteBuffer.wrap(new byte[]{3}))))
                .get(10, TimeUnit.SECONDS);
            var read = engine.readBatches(PARTITION, 100, 3, false);
            assertEquals(List.of(ByteBuffer.wrap(new byte[]{1}), ByteBuffer.wrap(new byte[]{2}),
                ByteBuffer.wrap(new byte[]{3})), read.batches());
            assertEquals(2, engine.localCacheHitCount());
            assertEquals(1, engine.localCacheMissCount());
            assertEquals(1, wal.reads);
            assertEquals(130, engine.readBatches(PARTITION, 125, 1, false).firstBatchOffset());
        }
    }

    @Test
    void mixedReadProbesConfirmedPrefixOnceAndRetriesTheFirstMiss() throws Exception {
        var wal = new ReadMutationWal(new FileSharedWal(tempDir.resolve("prefix-probes"), 1024 * 1024, 4096));
        try (var buffers = mockConstruction(ConfirmedBatchBuffer.class);
             var engine = new SharedStorageEngine(wal, null, 0, 4096)) {
            var cache = buffers.constructed().get(0);
            when(cache.enabled()).thenReturn(true);
            List<WalLocation> locations = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                var bytes = new byte[] {(byte) i};
                var location = engine.appendData(PARTITION, 3, i, i, ByteBuffer.wrap(bytes)).get(10, TimeUnit.SECONDS);
                locations.add(location);
                var record = WalRecord.data(1, 2, 0, 3, i, i, bytes);
                if (i == 15) {
                    // An asynchronous publication made the first miss visible before the mixed read.
                    when(cache.get(PARTITION, location)).thenReturn(null).thenReturn(record);
                } else {
                    when(cache.get(PARTITION, location)).thenReturn(record);
                }
            }
            var read = engine.readBatches(PARTITION, 0, 16, false);
            assertEquals(16, read.batches().size());
            for (int i = 0; i < locations.size(); i++) {
                verify(cache, times(i == 15 ? 2 : 1)).get(PARTITION, locations.get(i));
                assertEquals(i, read.batches().get(i).get());
                assertTrue(read.batches().get(i).isReadOnly());
            }
            assertEquals(16, engine.localCacheHitCount());
            assertEquals(0, engine.localCacheMissCount());
            assertEquals(0, wal.reads);
        }
    }

    @Test
    void mixedReadDropsTheEntirePrefixWhenTruncationRemovesOneAddress() throws Exception {
        var wal = new ReadMutationWal(new FileSharedWal(tempDir.resolve("prefix-truncate"), 1024 * 1024, 4096));
        try (var buffers = mockConstruction(ConfirmedBatchBuffer.class);
             var engine = new SharedStorageEngine(wal, null, 0, 4096)) {
            var cache = buffers.constructed().get(0);
            when(cache.enabled()).thenReturn(true);
            var a = engine.appendData(PARTITION, 3, 100, 109, ByteBuffer.wrap(new byte[]{1})).join();
            var b = engine.appendData(PARTITION, 3, 110, 119, ByteBuffer.wrap(new byte[]{2})).join();
            var c = engine.appendData(PARTITION, 3, 120, 129, ByteBuffer.wrap(new byte[]{3})).join();
            when(cache.get(PARTITION, a)).thenReturn(WalRecord.data(1, 2, 0, 3, 100, 109, new byte[]{1}));
            when(cache.get(PARTITION, b)).thenReturn(WalRecord.data(1, 2, 0, 3, 110, 119, new byte[]{2}));
            when(cache.get(PARTITION, c)).thenAnswer(call -> {
                engine.truncate(PARTITION, 4, 110).get(10, TimeUnit.SECONDS);
                return null;
            });
            // No remote copy exists for the removed tail. Only the surviving address can count as a hit.
            assertThrows(IOException.class, () -> engine.readBatches(PARTITION, 100, 3, false));
            verify(cache, times(2)).get(PARTITION, a);
            verify(cache).get(PARTITION, b);
            assertEquals(1, engine.localCacheHitCount());
            assertEquals(0, wal.reads);
        }
    }

    @Test
    void mixedReadFencesRetainedHitsAndRechecksThemAfterColdIo() throws Exception {
        var wal = new ReadMutationWal(new FileSharedWal(tempDir.resolve("prefix-fence"), 1024 * 1024, 4096));
        try (var engine = new SharedStorageEngine(wal, null, 0, 4096)) {
            engine.appendOwnedBatchGroup(PARTITION, List.of(
                new SharedStorageEngine.OwnedDataBatch(3, 100, 109, ByteBuffer.wrap(new byte[]{1}))))
                .get(10, TimeUnit.SECONDS);
            append(engine, 110, 119, 2);
            wal.failCachedRead = true;
            assertThrows(IOException.class, () -> engine.readBatches(PARTITION, 100, 2, false));
            assertEquals(0, wal.reads);
            wal.failCachedRead = false;
            wal.afterNextRead(() -> engine.appendData(PARTITION, 3, 100, 109, ByteBuffer.wrap(new byte[]{3})).join());
            assertThrows(WalCorruptionException.class, () -> engine.readBatches(PARTITION, 100, 2, false));
            assertEquals(1, wal.reads);
            assertEquals(List.of(ByteBuffer.wrap(new byte[]{3}), ByteBuffer.wrap(new byte[]{2})),
                engine.readBatches(PARTITION, 100, 2, false).batches());
        }
    }

    @Test
    void onlyExplicitlyOwnedRingReadsCanReuseColdPayloads() throws Exception {
        try (var backend = new FileChannelWalIoBackend();
             var engine = new SharedStorageEngine(CoordinatedRingWalAdapter.createWithBankedCheckpoints(
                 tempDir.resolve("owned-cold"), backend, 16 * 4096L, 4096, 0, 16, 16 * 4096L), null, 129)) {
            append(engine, 100, 109, 1);
            append(engine, 110, 119, 2);
            var cold = engine.readBatches(PARTITION, 100, 1, false);
            assertTrue(cold.reusableSingleBatch());
            assertEquals(1, engine.localCacheMissCount());
            assertEquals(129, engine.localCacheBytes());
            var second = engine.readLocal(PARTITION, 110).orElseThrow();
            assertSame(second, engine.readLocal(PARTITION, 110).orElseThrow());
            assertEquals(1, engine.localCacheEvictionCount());
            assertEquals(1, cold.batches().get(0).get(), "the first result survives eviction");
        }
        var wal = new ReadMutationWal(new FileSharedWal(tempDir.resolve("unknown-cold"), 1024 * 1024, 4096));
        try (var engine = new SharedStorageEngine(wal, null, 129)) {
            append(engine, 100, 109, 1);
            assertFalse(engine.readBatches(PARTITION, 100, 1, false).reusableSingleBatch());
            assertTrue(engine.readBatches(PARTITION, 100, 1, false).reusableSingleBatch());
            assertEquals(1, wal.reads);
        }
    }

    @Test
    void selectedLocalBatchCannotBeReplacedAtSameOffsetsEpochAndLength() throws Exception {
        var wal = new ReadMutationWal(new FileSharedWal(tempDir.resolve("selected-local-replaced"), 1024 * 1024, 4096));
        try (var buffers = mockConstruction(ConfirmedBatchBuffer.class);
             var engine = new SharedStorageEngine(wal, null, 0, 4096)) {
            var cache = buffers.constructed().get(0);
            when(cache.enabled()).thenReturn(true);
            var first = engine.appendData(PARTITION, 3, 100, 109, ByteBuffer.wrap(new byte[]{1})).join();
            var next = engine.appendData(PARTITION, 3, 110, 119, ByteBuffer.wrap(new byte[]{2})).join();
            when(cache.get(PARTITION, first)).thenReturn(WalRecord.data(1, 2, 0, 3, 100, 109, new byte[]{1}));
            // Selection has finished. Replace the retained prefix just before entering the mixed reader.
            when(cache.get(PARTITION, next)).thenAnswer(call -> {
                append(engine, 100, 109, 3);
                return null;
            });
            assertThrows(WalCorruptionException.class, () -> engine.readBatches(PARTITION, 100, 2, false));
            assertEquals(0, wal.reads);
            assertEquals(0, engine.localCacheHitCount());
        }
    }

    /**
     * Deterministic read/commit interleaving without timing sleeps or
     * weakening the File WAL's real append/force durability semantics.
     */
    private static final class ReadMutationWal implements SharedWal {
        private final SharedWal delegate;
        private Runnable onNextRead;
        private Runnable onNextValidation;
        private int reads;
        private boolean failCachedRead;
        private CompletableFuture<Void> nextAppendGate;
        private List<WalRecord> lastAppended;

        private ReadMutationWal(SharedWal delegate) {
            this.delegate = delegate;
        }

        private void afterNextRead(Runnable hook) {
            this.onNextRead = hook;
        }

        @Override
        public CompletableFuture<List<WalAppendResult>> appendBatch(List<WalRecord> records) {
            lastAppended = List.copyOf(records);
            CompletableFuture<List<WalAppendResult>> result = delegate.appendBatch(records);
            CompletableFuture<Void> gate = nextAppendGate;
            nextAppendGate = null;
            return gate == null ? result : result.thenCombine(gate, (locations, ignored) -> locations);
        }

        @Override
        public boolean supportsCachedRead() {
            return delegate.supportsCachedRead();
        }

        @Override
        public void validateCachedRead() throws IOException {
            if (failCachedRead) throw new IOException("injected cache read fence");
            delegate.validateCachedRead();
            Runnable hook = onNextValidation;
            onNextValidation = null;
            if (hook != null) hook.run();
        }

        @Override
        public WalRecord read(WalLocation location) throws IOException {
            reads++;
            WalRecord record = delegate.read(location);
            Runnable hook = onNextRead;
            onNextRead = null;
            if (hook != null) {
                hook.run();
            }
            return record;
        }

        @Override
        public void replay(WalReplayConsumer consumer) throws IOException {
            delegate.replay(consumer);
        }

        @Override
        public long usedBytes() {
            return delegate.usedBytes();
        }

        @Override
        public long capacityBytes() {
            return delegate.capacityBytes();
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }

    private SharedStorageEngine engine(String name) throws Exception {
        return new SharedStorageEngine(new FileSharedWal(tempDir.resolve(name), 1024 * 1024, 4096));
    }

    private static void append(SharedStorageEngine engine, long firstOffset, long lastOffset, int marker) throws Exception {
        engine.appendData(
            PARTITION,
            3,
            firstOffset,
            lastOffset,
            ByteBuffer.wrap(new byte[]{(byte) marker})
        ).get(10, TimeUnit.SECONDS);
    }

    private static SharedObjectMetadata object(long objectId, long start, long end, long checksum) {
        int length = Math.toIntExact(end - start);
        return new SharedObjectMetadata(
            objectId,
            length,
            checksum,
            List.of(new SharedObjectRange(PARTITION, new OffsetRange(start, end), 3, 0, length, checksum))
        );
    }
}
