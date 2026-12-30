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
package org.apache.kafka.storage.internals.shared.metadata;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RemoteObjectIndexTest {
    private static final SharedPartitionId PARTITION = new SharedPartitionId(1, 2, 0);
    private static final SharedPartitionId OTHER_PARTITION = new SharedPartitionId(3, 4, 1);

    @Test
    void appendLookupTracksSparseRangesAcrossRestore() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        assertTrue(index.findForAppend(PARTITION, 0).isEmpty());
        // Checkpoint order need not be offset order. The hole at the head must not hide later data.
        index.restore(List.of(
            new RemoteObjectIndex.RangeReference(30, range(PARTITION, 150, 200, 888)),
            new RemoteObjectIndex.RangeReference(31, range(PARTITION, 50, 100, 777)),
            new RemoteObjectIndex.RangeReference(32, range(OTHER_PARTITION, 10, 20, 999))));
        assertEquals(30, index.findForAppend(PARTITION, 150).orElseThrow().objectId());
        assertEquals(32, index.findForAppend(OTHER_PARTITION, 10).orElseThrow().objectId());
        index.add(object(10, 0, 50, 123));
        assertEquals(30, index.findForAppend(PARTITION, 199).orElseThrow().objectId());
        assertTrue(index.findForAppend(PARTITION, 100).isEmpty());
        assertTrue(index.findForAppend(PARTITION, 200).isEmpty());
        assertEquals(30, index.rangesFrom(PARTITION, 100).next().objectId());
        assertFalse(index.rangesFrom(PARTITION, 200).hasNext());
        assertFalse(index.rangesFrom(OTHER_PARTITION, 20).hasNext());
        index.add(object(11, 200, 250, 456));
        index.add(object(12, 150, 200, 888));
        assertEquals(11, index.rangesFrom(PARTITION, 200).next().objectId());
        assertFalse(index.rangesFrom(PARTITION, Long.MAX_VALUE).hasNext());
        assertEquals(12, index.findForAppend(PARTITION, 150).orElseThrow().objectId());
        for (long offset : new long[] {0, 49, 50, 99, 100, 149, 150, 199, 200, 249, 250, Long.MAX_VALUE}) {
            assertEquals(index.find(PARTITION, offset), index.findForAppend(PARTITION, offset));
        }
    }

    @Test
    void rangeIteratorStartsAtContainingOrNextBatch() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        index.add(object(10, 0, 100, 777));
        index.add(object(11, 150, 200, 888));
        var covering = index.rangesFrom(PARTITION, 50);
        assertEquals(0, covering.next().range().offsets().startOffset());
        assertEquals(150, covering.next().range().offsets().startOffset());
        assertFalse(covering.hasNext());
        assertEquals(150, index.rangesFrom(PARTITION, 100).next().range().offsets().startOffset());
        assertFalse(index.rangesFrom(PARTITION, 200).hasNext());
        assertThrows(IllegalArgumentException.class, () -> index.rangesFrom(PARTITION, -1));
    }

    @Test
    void shouldTrackHolesAndMergeCoverage() {
        PartitionRemoteCoverage coverage = new PartitionRemoteCoverage();
        coverage.add(new OffsetRange(0, 100));
        coverage.add(new OffsetRange(150, 200));
        coverage.add(new OffsetRange(200, 250));

        assertEquals(List.of(new OffsetRange(0, 100), new OffsetRange(150, 250)), coverage.snapshot());
        assertEquals(100, coverage.contiguousEnd(0));
        assertEquals(List.of(new OffsetRange(100, 150), new OffsetRange(250, 300)), coverage.missingRanges(0, 300));
    }

    @Test
    void revisionAdvancesOnlyWhenPartitionReadViewChanges() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        assertEquals(0L, index.revision(PARTITION));
        assertEquals(0L, index.revision(OTHER_PARTITION));

        index.add(object(10, 0, 100, 777));
        assertEquals(1L, index.revision(PARTITION));

        // A physical duplicate with identical logical content keeps the existing read reference.
        index.add(object(11, 0, 100, 777));
        assertEquals(1L, index.revision(PARTITION));

        // Replaying the exact same authoritative object is also idempotent.
        index.add(object(10, 0, 100, 777));
        assertEquals(1L, index.revision(PARTITION));

        index.add(object(12, 100, 200, 888));
        assertEquals(2L, index.revision(PARTITION));

        index.add(object(13, OTHER_PARTITION, 0, 100, 999));
        assertEquals(2L, index.revision(PARTITION));
        assertEquals(1L, index.revision(OTHER_PARTITION));

        RemoteObjectIndex legacy = new RemoteObjectIndex();
        SharedObjectRange legacyRange = range(PARTITION, 0, 100, 777);
        legacy.restore(List.of(new RemoteObjectIndex.RangeReference(10, legacyRange)));
        assertEquals(1L, legacy.revision(PARTITION));
        legacy.add(object(10, 0, 100, 777));
        assertEquals(2L, legacy.revision(PARTITION),
            "Upgrading an unknown legacy descriptor changes the remote read reference exactly once");
        legacy.add(object(10, 0, 100, 777));
        assertEquals(2L, legacy.revision(PARTITION));
    }

    @Test
    void shouldAcceptPhysicalDuplicateWithIdenticalLogicalContent() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        index.add(object(10, 0, 100, 777));
        index.add(object(11, 0, 100, 777));

        assertTrue(index.coverage(PARTITION).covers(new OffsetRange(0, 100)));
        assertEquals(1, index.ranges(PARTITION).size());
        assertEquals(10, index.find(PARTITION, 50).orElseThrow().objectId());
    }

    @Test
    void publicationResultMarksFullyRedundantPhysicalDuplicate() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        RemoteObjectIndex.PublicationResult first = index.add(object(10, 0, 100, 777));
        RemoteObjectIndex.PublicationResult duplicate = index.add(object(11, 0, 100, 777));

        assertTrue(first.readViewChanged());
        assertTrue(first.objectReferenced());
        assertFalse(duplicate.readViewChanged());
        assertFalse(duplicate.objectReferenced());
        assertEquals(10, index.find(PARTITION, 50).orElseThrow().objectId());
    }

    @Test
    void physicalDuplicateReplayOrderConvergesAcrossReplicasWithoutGrantingGc() {
        SharedObjectMetadata low = object(10L, 0L, 100L, 777L);
        SharedObjectMetadata high = object(20L, 0L, 100L, 777L);
        RemoteObjectIndex firstReplica = new RemoteObjectIndex();
        RemoteObjectIndex secondReplica = new RemoteObjectIndex();

        firstReplica.add(high);
        assertEquals(20L, firstReplica.find(PARTITION, 50L).orElseThrow().objectId());
        RemoteObjectIndex.PublicationResult canonical = firstReplica.add(low);
        assertTrue(canonical.readViewChanged());
        assertTrue(canonical.objectReferenced());
        assertEquals(2L, firstReplica.revision(PARTITION));

        secondReplica.add(low);
        RemoteObjectIndex.PublicationResult duplicate = secondReplica.add(high);
        assertFalse(duplicate.readViewChanged());
        assertFalse(duplicate.objectReferenced());
        assertEquals(1L, secondReplica.revision(PARTITION));

        assertEquals(
            firstReplica.find(PARTITION, 50L).orElseThrow(),
            secondReplica.find(PARTITION, 50L).orElseThrow()
        );
        assertEquals(10L, firstReplica.find(PARTITION, 50L).orElseThrow().objectId());
        assertFalse(firstReplica.referencesObject(20L));
        // Local non-selection is deliberately NOT a physical DELETE grant.
        assertFalse(secondReplica.referencesObject(20L));
    }

    @Test
    void secondLowestCommittedCopyRemainsTheOnlyBoundedReadFallback() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        index.add(object(40L, 0L, 100L, 777L));
        index.add(object(30L, 0L, 100L, 777L));
        index.add(object(10L, 0L, 100L, 777L));
        index.add(object(20L, 0L, 100L, 777L));

        RemoteObjectIndex.RangeReference selected = index.find(PARTITION, 50L).orElseThrow();
        assertEquals(10L, selected.objectId());
        assertEquals(20L, index.findEquivalentAlternative(selected).orElseThrow().objectId());
        RemoteObjectIndex.RangeReference failedSecond =
            new RemoteObjectIndex.RangeReference(20L, range(PARTITION, 0L, 100L, 777L));
        assertEquals(10L, index.findEquivalentAlternative(failedSecond).orElseThrow().objectId());
        RemoteObjectIndex.RangeReference unrelated =
            new RemoteObjectIndex.RangeReference(50L, range(PARTITION, 0L, 100L, 778L));
        assertTrue(index.findEquivalentAlternative(unrelated).isEmpty());
    }

    @Test
    void fallbackSnapshotWaitsForAtomicMetadataPublication() throws Exception {
        RemoteObjectIndex index = new RemoteObjectIndex();
        index.add(object(30L, 0L, 100L, 777L));
        index.add(object(40L, 0L, 100L, 777L));
        RemoteObjectIndex.RangeReference failed = index.find(PARTITION, 50L).orElseThrow();
        CountDownLatch started = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Long> fallback;
            synchronized (index) {
                fallback = executor.submit(() -> {
                    started.countDown();
                    return index.findEquivalentAlternative(failed).orElseThrow().objectId();
                });
                assertTrue(started.await(5L, TimeUnit.SECONDS));
                assertThrows(TimeoutException.class,
                    () -> fallback.get(30L, TimeUnit.MILLISECONDS),
                    "The exceptional read path must not observe half-published object maps");
                // New COMMITTED object changes both canonical and alternate.
                index.add(object(10L, 0L, 100L, 777L));
            }
            assertEquals(10L, fallback.get(10L, TimeUnit.SECONDS));
            assertEquals(30L, index.findEquivalentAlternative(
                index.find(PARTITION, 50L).orElseThrow()
            ).orElseThrow().objectId());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void invalidPackedObjectCannotPublishAnAlternateBeforeLaterRangeConflict() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        index.add(object(10L, PARTITION, 0L, 100L, 777L));
        index.add(object(30L, OTHER_PARTITION, 0L, 100L, 900L));
        long before = index.revision(PARTITION);

        SharedObjectMetadata conflicting = new SharedObjectMetadata(
            20L, 200L, 999L,
            List.of(
                range(PARTITION, 0L, 100L, 777L),
                range(OTHER_PARTITION, 0L, 100L, 901L)
            )
        );
        assertThrows(RemoteMetadataConflictException.class, () -> index.add(conflicting));
        RemoteObjectIndex.RangeReference primary = index.find(PARTITION, 50L).orElseThrow();
        assertEquals(10L, primary.objectId());
        assertTrue(index.findEquivalentAlternative(primary).isEmpty());
        assertEquals(before, index.revision(PARTITION));
        assertEquals(30L, index.find(OTHER_PARTITION, 50L).orElseThrow().objectId());
    }

    @Test
    void immutableAlternateDescriptorCannotChangeOnSameObjectReplay() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        index.add(object(10L, 0L, 100L, 777L));
        index.add(object(20L, 0L, 100L, 777L));
        RemoteObjectIndex.RangeReference original = index.findEquivalentAlternative(
            index.find(PARTITION, 50L).orElseThrow()
        ).orElseThrow();
        assertEquals(20L, original.objectId());

        SharedObjectMetadata conflicting = new SharedObjectMetadata(
            20L, 101L, 778L, List.of(range(PARTITION, 0L, 100L, 777L))
        );
        assertThrows(RemoteMetadataConflictException.class, () -> index.add(conflicting));
        assertEquals(original, index.findEquivalentAlternative(
            index.find(PARTITION, 50L).orElseThrow()
        ).orElseThrow());
    }

    @Test
    void publicationResultKeepsSamePhysicalObjectReplayReferenced() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        index.add(object(10, 0, 100, 777));

        RemoteObjectIndex.PublicationResult replay = index.add(object(10, 0, 100, 777));

        assertFalse(replay.readViewChanged());
        assertTrue(replay.objectReferenced());
    }

    @Test
    void publicationResultKeepsPartiallyRedundantMultiRangeObjectReferenced() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        index.add(object(10, PARTITION, 0, 100, 777));

        SharedObjectMetadata mixed = new SharedObjectMetadata(
            11,
            200,
            999,
            List.of(
                range(PARTITION, 0, 100, 777),
                range(OTHER_PARTITION, 100, 200, 888)
            )
        );
        RemoteObjectIndex.PublicationResult publication = index.add(mixed);

        assertTrue(publication.readViewChanged());
        assertTrue(publication.objectReferenced());
        assertEquals(10, index.find(PARTITION, 50).orElseThrow().objectId());
        assertEquals(11, index.find(OTHER_PARTITION, 150).orElseThrow().objectId());
    }

    @Test
    void shouldRejectPhysicalDuplicateWithDifferentLeaderEpoch() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        index.add(object(10, 0, 100, 777));

        SharedObjectRange conflictingRange = new SharedObjectRange(
            PARTITION,
            new OffsetRange(0, 100),
            4,
            0,
            100,
            777
        );
        SharedObjectMetadata conflicting = new SharedObjectMetadata(
            11,
            100,
            777,
            List.of(conflictingRange)
        );

        assertThrows(RemoteMetadataConflictException.class, () -> index.add(conflicting));
        assertEquals(10, index.find(PARTITION, 50).orElseThrow().objectId());
    }

    @Test
    void shouldRestoreDurableLocalReferencesBeforeAuthoritativeReplay() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        SharedObjectRange first = range(PARTITION, 0, 100, 777);
        SharedObjectRange second = range(OTHER_PARTITION, 100, 200, 888);

        index.restore(List.of(
            new RemoteObjectIndex.RangeReference(10, first),
            new RemoteObjectIndex.RangeReference(11, second)
        ));

        assertTrue(index.coverage(PARTITION).covers(new OffsetRange(0, 100)));
        assertTrue(index.coverage(OTHER_PARTITION).covers(new OffsetRange(100, 200)));
        assertEquals(10, index.find(PARTITION, 50).orElseThrow().objectId());
        assertEquals(11, index.find(OTHER_PARTITION, 150).orElseThrow().objectId());

        // Later Kafka metadata replay of the same authoritative logical range is idempotent.
        index.add(object(99, 0, 100, 777));
        assertEquals(10, index.find(PARTITION, 50).orElseThrow().objectId());
    }

    @Test
    void shouldUpgradeLegacyReferenceDescriptorWhenSameObjectReplayed() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        SharedObjectRange legacyRange = range(PARTITION, 0, 100, 777);
        index.restore(List.of(new RemoteObjectIndex.RangeReference(10, legacyRange)));

        assertFalse(index.find(PARTITION, 50).orElseThrow().hasObjectDescriptor());

        SharedObjectMetadata authoritative = object(10, 0, 100, 777);
        index.add(authoritative);

        RemoteObjectIndex.RangeReference upgraded = index.find(PARTITION, 50).orElseThrow();
        assertTrue(upgraded.hasObjectDescriptor());
        assertEquals(authoritative.objectSize(), upgraded.objectSize());
        assertEquals(authoritative.objectChecksum(), upgraded.objectChecksum());
    }

    @Test
    void shouldRejectDescriptorChangeForSamePhysicalObject() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        index.add(object(10, 0, 100, 777));

        SharedObjectMetadata conflicting = new SharedObjectMetadata(
            10,
            101,
            778,
            List.of(range(PARTITION, 0, 100, 777))
        );
        assertThrows(RemoteMetadataConflictException.class, () -> index.add(conflicting));
    }

    @Test
    void shouldRejectDifferentKafkaByteLengthWithSameOffsetsEpochAndCrc() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        index.add(object(10L, 0L, 100L, 777L));
        RemoteObjectIndex.RangeReference primary = index.find(PARTITION, 50L).orElseThrow();
        long priorRevision = index.revision(PARTITION);
        SharedObjectRange incompatible = new SharedObjectRange(
            PARTITION, new OffsetRange(0L, 100L), 3, 0L, 101, 777L
        );
        SharedObjectMetadata conflicting = new SharedObjectMetadata(
            11L, 101L, 778L, List.of(incompatible)
        );
        assertThrows(RemoteMetadataConflictException.class, () -> index.add(conflicting));
        assertEquals(primary, index.find(PARTITION, 50L).orElseThrow());
        assertTrue(index.findEquivalentAlternative(primary).isEmpty());
        assertEquals(priorRevision, index.revision(PARTITION));
        assertEquals(1, index.ranges(PARTITION).size());
    }

    @Test
    void laterPackedLengthConflictCannotPublishAnEarlierLowerObjectId() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        index.add(object(10L, PARTITION, 0L, 100L, 777L));
        index.add(object(20L, OTHER_PARTITION, 0L, 100L, 888L));
        long partitionRevision = index.revision(PARTITION);
        long otherRevision = index.revision(OTHER_PARTITION);

        SharedObjectMetadata conflicting = new SharedObjectMetadata(
            5L, 201L, 1234L,
            List.of(
                range(PARTITION, 0L, 100L, 777L),
                new SharedObjectRange(
                    OTHER_PARTITION, new OffsetRange(0L, 100L), 3, 100L, 101, 888L
                )
            )
        );
        assertThrows(RemoteMetadataConflictException.class, () -> index.add(conflicting));
        RemoteObjectIndex.RangeReference primary = index.find(PARTITION, 50L).orElseThrow();
        RemoteObjectIndex.RangeReference other = index.find(OTHER_PARTITION, 50L).orElseThrow();
        assertEquals(10L, primary.objectId());
        assertEquals(20L, other.objectId());
        assertTrue(index.findEquivalentAlternative(primary).isEmpty());
        assertTrue(index.findEquivalentAlternative(other).isEmpty());
        assertEquals(partitionRevision, index.revision(PARTITION));
        assertEquals(otherRevision, index.revision(OTHER_PARTITION));
    }

    @Test
    void shouldRejectConflictingDuplicateContent() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        index.add(object(10, 0, 100, 777));

        assertThrows(RemoteMetadataConflictException.class, () ->
            index.add(object(11, 0, 100, 778)));
    }

    @Test
    void shouldRejectPartiallyOverlappingRemoteRanges() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        index.add(object(10, 0, 100, 777));

        assertThrows(RemoteMetadataConflictException.class, () ->
            index.add(object(11, 50, 150, 777)));
    }

    @Test
    void objectConflictMustNotPublishEarlierRangesFromTheSameObject() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        index.add(object(10, OTHER_PARTITION, 0, 100, 900));

        SharedObjectMetadata conflicting = new SharedObjectMetadata(
            11,
            200,
            1234,
            List.of(
                range(PARTITION, 0, 100, 777),
                range(OTHER_PARTITION, 0, 100, 901)
            )
        );

        assertThrows(RemoteMetadataConflictException.class, () -> index.add(conflicting));
        assertTrue(index.ranges(PARTITION).isEmpty());
        assertFalse(index.coverage(PARTITION).covers(new OffsetRange(0, 100)));
        assertEquals(1, index.ranges(OTHER_PARTITION).size());
        assertEquals(10, index.find(OTHER_PARTITION, 50).orElseThrow().objectId());
    }

    @Test
    void readReferenceScanIncludesFallbackButNotDiscardedThirdCopy() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        index.add(object(40L, 0L, 100L, 777L));
        index.add(object(20L, 0L, 100L, 777L));
        index.add(object(10L, 0L, 100L, 777L));

        RemoteObjectIndex.RangeReference preferred = index.find(PARTITION, 50L).orElseThrow();
        assertEquals(10L, preferred.objectId());
        assertEquals(20L, index.findEquivalentAlternative(preferred).orElseThrow().objectId());

        assertTrue(index.referencesObjectIncludingAlternates(10L));
        assertFalse(index.referencesObject(20L),
            "The legacy primary-only API must preserve its established semantics");
        assertTrue(index.referencesObjectIncludingAlternates(20L),
            "The fallback object can still be read after primary S3 failure");
        assertFalse(index.referencesObjectIncludingAlternates(40L),
            "The third physical copy is not retained as a bounded read fallback");
    }

    @Test
    void readReferenceScanIncludesAllPackedPartitionsAndRejectsInvalidId() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        SharedObjectMetadata packed = new SharedObjectMetadata(
            41L, 200L, 777L,
            List.of(
                new SharedObjectRange(PARTITION, new OffsetRange(0L, 100L),
                    3, 0L, 100, 777L),
                new SharedObjectRange(OTHER_PARTITION, new OffsetRange(10L, 110L),
                    3, 100L, 100, 888L)
            )
        );
        index.add(packed);

        assertTrue(index.referencesObjectIncludingAlternates(41L));
        assertFalse(index.referencesObjectIncludingAlternates(42L));
        assertThrows(IllegalArgumentException.class,
            () -> index.referencesObjectIncludingAlternates(0L));
        assertEquals(41L, index.find(OTHER_PARTITION, 20L).orElseThrow().objectId());
    }

    @Test
    void alternateOnlyPublicationAdvancesPhysicalReadGenerationWithoutPrimaryRevision() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        RemoteObjectIndex.PhysicalReadReferenceSnapshot absent =
            index.physicalReadReferenceSnapshot(20L);
        assertEquals(0L, absent.publicationGeneration());
        assertFalse(absent.referenced());

        index.add(object(10L, 0L, 100L, 777L));
        long primaryRevision = index.revision(PARTITION);
        RemoteObjectIndex.PhysicalReadReferenceSnapshot beforeAlternate =
            index.physicalReadReferenceSnapshot(20L);
        assertFalse(beforeAlternate.referenced());

        index.add(object(20L, 0L, 100L, 777L));
        RemoteObjectIndex.PhysicalReadReferenceSnapshot afterAlternate =
            index.physicalReadReferenceSnapshot(20L);
        assertTrue(afterAlternate.referenced());
        assertTrue(afterAlternate.publicationGeneration() > beforeAlternate.publicationGeneration());
        assertEquals(primaryRevision, index.revision(PARTITION),
            "An alternate-only publication must not alter the primary read revision");
        assertFalse(index.referencesObject(20L));
    }

    @Test
    void duplicateReplayAndRejectedConflictDoNotAdvancePhysicalReadGeneration() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        SharedObjectMetadata first = object(10L, 0L, 100L, 777L);
        index.add(first);
        RemoteObjectIndex.PhysicalReadReferenceSnapshot stable =
            index.physicalReadReferenceSnapshot(10L);
        index.add(first);
        assertEquals(stable, index.physicalReadReferenceSnapshot(10L),
            "Identical COMMITTED metadata replay must not create a false read-view change");
        assertThrows(RemoteMetadataConflictException.class,
            () -> index.add(object(11L, 0L, 100L, 778L)));
        assertEquals(stable, index.physicalReadReferenceSnapshot(10L),
            "Failed conflict staging must not advance the published physical read generation");

        index.add(object(20L, 0L, 100L, 777L));
        RemoteObjectIndex.PhysicalReadReferenceSnapshot newView =
            index.physicalReadReferenceSnapshot(10L);
        assertTrue(newView.publicationGeneration() > stable.publicationGeneration());
    }

    @Test
    void physicalReadViewSnapshotIncludesAllPackedPrimaryAndFallbackPaths() {
        RemoteObjectIndex index = new RemoteObjectIndex();
        SharedObjectMetadata packed = new SharedObjectMetadata(
            41L, 200L, 777L, List.of(
                new SharedObjectRange(PARTITION, new OffsetRange(0L, 100L), 3, 0L, 100, 777L),
                new SharedObjectRange(OTHER_PARTITION, new OffsetRange(0L, 100L), 3, 100L, 100, 888L)
            )
        );
        index.add(packed);
        assertTrue(index.physicalReadReferenceSnapshot(41L).referenced());
        RemoteObjectIndex.PhysicalReadReferenceSnapshot unreferenced =
            index.physicalReadReferenceSnapshot(42L);
        assertFalse(unreferenced.referenced());
        assertEquals(index.physicalReadReferenceSnapshot(41L).publicationGeneration(),
            unreferenced.publicationGeneration());
        assertThrows(IllegalArgumentException.class,
            () -> index.physicalReadReferenceSnapshot(-1L));
    }

    private static SharedObjectMetadata object(long objectId, long start, long end, long checksum) {
        return object(objectId, PARTITION, start, end, checksum);
    }

    private static SharedObjectMetadata object(
        long objectId,
        SharedPartitionId partition,
        long start,
        long end,
        long checksum
    ) {
        int length = Math.toIntExact(end - start);
        return new SharedObjectMetadata(
            objectId,
            length,
            checksum,
            List.of(range(partition, start, end, checksum))
        );
    }

    private static SharedObjectRange range(
        SharedPartitionId partition,
        long start,
        long end,
        long checksum
    ) {
        int length = Math.toIntExact(end - start);
        return new SharedObjectRange(
            partition,
            new OffsetRange(start, end),
            3,
            0,
            length,
            checksum
        );
    }
}
