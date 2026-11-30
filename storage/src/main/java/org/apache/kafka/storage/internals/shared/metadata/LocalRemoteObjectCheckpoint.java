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

import org.apache.kafka.common.utils.Utils;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.LongFunction;
import java.util.zip.CRC32C;

/**
 * Crash-safe local snapshot of authoritative remote Kafka batch references.
 *
 * <p>The compacted Kafka metadata topic remains the cluster source of truth. This checkpoint is a broker-local recovery
 * accelerator and, more importantly, the durable prerequisite for deleting a WAL payload: after an unclean restart the
 * broker can reconstruct the logical cold ranges before the metadata client and S3 client are brought online.</p>
 *
 * <p>Visibility follows durability. A newly committed reference is published to readers only after a temporary file is
 * fsynced, atomically renamed over the previous checkpoint, and the parent directory is fsynced. Corrupt checkpoints
 * fail closed because the corresponding WAL bytes may already have been reclaimed.</p>
 */
public final class LocalRemoteObjectCheckpoint {
    static final int MAGIC = 0x4b524331; // KRC checkpoint family
    static final short LEGACY_VERSION = 1;
    static final short VERSION = 2;
    static final String FILE_NAME = "remote-object-ranges.checkpoint";
    private static final int HEADER_BYTES = Integer.BYTES + Short.BYTES + Short.BYTES + Integer.BYTES;
    private static final int ENTRY_V1_BYTES =
        Long.BYTES + Long.BYTES + Long.BYTES + Integer.BYTES + Integer.BYTES +
            Long.BYTES + Long.BYTES + Long.BYTES + Integer.BYTES + Long.BYTES;
    private static final int ENTRY_V2_BYTES = ENTRY_V1_BYTES + Long.BYTES + Long.BYTES;
    private static final int CHECKSUM_BYTES = Integer.BYTES;

    private final Path directory;
    private final Path checkpoint;
    private volatile Snapshot snapshot;

    public LocalRemoteObjectCheckpoint(Path directory) throws IOException {
        this.directory = Objects.requireNonNull(directory, "directory");
        Files.createDirectories(directory);
        this.checkpoint = directory.resolve(FILE_NAME);
        this.snapshot = new Snapshot(load());
    }

    /** Pins the immutable range map published after the last successful checkpoint durability barrier. */
    public Snapshot snapshot() {
        return snapshot;
    }

    public Optional<RemoteObjectIndex.RangeReference> find(SharedPartitionId partition, long offset) {
        return snapshot.find(partition, offset);
    }

    public static final class Snapshot {
        private final Map<SharedPartitionId, NavigableMap<Long, RemoteObjectIndex.RangeReference>> byPartition;

        private Snapshot(Map<SharedPartitionId, NavigableMap<Long, RemoteObjectIndex.RangeReference>> ranges) {
            this.byPartition = immutable(ranges);
        }

        public Optional<RemoteObjectIndex.RangeReference> find(SharedPartitionId partition, long offset) {
            Objects.requireNonNull(partition, "partition");
            NavigableMap<Long, RemoteObjectIndex.RangeReference> ranges = byPartition.get(partition);
            if (ranges == null) {
                return Optional.empty();
            }
            Map.Entry<Long, RemoteObjectIndex.RangeReference> floor = ranges.floorEntry(offset);
            if (floor == null) {
                return Optional.empty();
            }
            OffsetRange offsets = floor.getValue().range().offsets();
            return offsets.startOffset() <= offset && offset < offsets.endOffset()
                ? Optional.of(floor.getValue())
                : Optional.empty();
        }
    }

    public List<RemoteObjectIndex.RangeReference> ranges(
        SharedPartitionId partition,
        long startOffset,
        long endOffsetExclusive
    ) {
        Objects.requireNonNull(partition, "partition");
        if (startOffset < 0 || endOffsetExclusive < startOffset) {
            throw new IllegalArgumentException("invalid offset range");
        }
        NavigableMap<Long, RemoteObjectIndex.RangeReference> ranges = snapshot.byPartition.get(partition);
        if (ranges == null || startOffset == endOffsetExclusive) {
            return List.of();
        }
        List<RemoteObjectIndex.RangeReference> result = new ArrayList<>();
        Map.Entry<Long, RemoteObjectIndex.RangeReference> floor = ranges.floorEntry(startOffset);
        if (floor != null && floor.getValue().range().offsets().endOffset() > startOffset) {
            result.add(floor.getValue());
        }
        for (RemoteObjectIndex.RangeReference reference : ranges.tailMap(startOffset, true).values()) {
            if (!result.isEmpty() && result.get(result.size() - 1) == reference) {
                continue;
            }
            if (reference.range().offsets().startOffset() >= endOffsetExclusive) {
                break;
            }
            result.add(reference);
        }
        return List.copyOf(result);
    }

    public List<RemoteObjectIndex.RangeReference> references() {
        return flatten(snapshot.byPartition);
    }

    /**
     * Verifies that a durable local recovery reference still belongs to the
     * final, authoritative COMMITTED metadata image after its initial replay.
     *
     * <p>A local checkpoint may predate a historical object tombstone. WAL
     * payloads may already have been reclaimed, so a mismatch must fail
     * bootstrap rather than silently dropping a reference or serving
     * unauthenticated S3 bytes. This check never authorizes physical GC.</p>
     */
    public void validateAgainstCommittedInventory(List<SharedObjectMetadata> authoritative) throws IOException {
        Objects.requireNonNull(authoritative, "authoritative");
        List<RemoteObjectIndex.RangeReference> local = references();
        if (local.isEmpty()) {
            return;
        }
        Map<Long, SharedObjectMetadata> committed = new HashMap<>();
        for (SharedObjectMetadata object : authoritative) {
            Objects.requireNonNull(object, "committed object");
            if (committed.putIfAbsent(object.objectId(), object) != null) {
                throw new IOException("Duplicate COMMITTED object ID in authoritative replay: " + object.objectId());
            }
        }
        for (RemoteObjectIndex.RangeReference reference : local) {
            SharedObjectMetadata object = committed.get(reference.objectId());
            if (object == null) {
                throw new IOException(
                    "Local remote checkpoint object not COMMITTED after authoritative replay: " + reference.objectId()
                );
            }
            if (!object.ranges().contains(reference.range())) {
                throw new IOException(
                    "Local remote checkpoint range differs from authoritative COMMIT: " + reference.objectId()
                );
            }
            if (reference.hasObjectDescriptor()
                && (reference.objectSize() != object.objectSize()
                    || reference.objectChecksum() != object.objectChecksum())) {
                throw new IOException(
                    "Local remote checkpoint descriptor differs from authoritative COMMIT: " + reference.objectId()
                );
            }
        }
    }

    /**
     * Verify local durable references from the authoritative metadata image
     * without copying the cluster-wide COMMITTED inventory. Resolve each
     * packed object ID once and index its immutable batch ranges only once.
     * This is not authority for remote GC or local WAL reclamation.
     */
    public void validateAgainstCommittedLookup(
        LongFunction<Optional<SharedObjectMetadata>> lookup
    ) throws IOException {
        Objects.requireNonNull(lookup, "lookup");
        Map<Long, SharedObjectMetadata> objects = new HashMap<>();
        Map<Long, Set<SharedObjectRange>> indexedRanges = new HashMap<>();
        for (NavigableMap<Long, RemoteObjectIndex.RangeReference> ranges : snapshot.byPartition.values()) {
            for (RemoteObjectIndex.RangeReference reference : ranges.values()) {
                long objectId = reference.objectId();
                if (!objects.containsKey(objectId)) {
                    Optional<SharedObjectMetadata> found;
                    try {
                        found = Objects.requireNonNull(
                            lookup.apply(objectId), "COMMITTED lookup returned null"
                        );
                    } catch (RuntimeException failure) {
                        throw new IOException("Unable to check local checkpoint object " + objectId, failure);
                    }
                    if (found.isEmpty()) {
                        throw new IOException(
                            "Local remote checkpoint object not COMMITTED after authoritative replay: " + objectId
                        );
                    }
                    SharedObjectMetadata committed = found.get();
                    if (committed.objectId() != objectId) {
                        throw new IOException("Authoritative lookup returned incorrect physical object " + objectId);
                    }
                    objects.put(objectId, committed);
                    indexedRanges.put(objectId, Set.copyOf(committed.ranges()));
                }
                if (!indexedRanges.get(objectId).contains(reference.range())) {
                    throw new IOException(
                        "Local remote checkpoint range differs from authoritative COMMIT: " + objectId
                    );
                }
                SharedObjectMetadata committed = objects.get(objectId);
                if (reference.hasObjectDescriptor()
                    && (reference.objectSize() != committed.objectSize()
                        || reference.objectChecksum() != committed.objectChecksum())) {
                    throw new IOException(
                        "Local remote checkpoint descriptor differs from authoritative COMMIT: " + objectId
                    );
                }
            }
        }
    }

    /** Atomically merges one authoritative committed object into the local durable snapshot. */
    public void add(SharedObjectMetadata object) throws IOException {
        addAll(List.of(Objects.requireNonNull(object, "object")));
    }

    /**
     * Atomically merges many authoritative committed objects and crosses one checkpoint durability barrier.
     *
     * <p>This is used after metadata replay so thousands of COMMIT records do not translate into thousands of complete
     * checkpoint rewrites. Either the whole staged snapshot becomes durable and visible or the previous snapshot stays
     * authoritative for local WAL-reclaim purposes.</p>
     */
    public synchronized void addAll(List<SharedObjectMetadata> objects) throws IOException {
        Objects.requireNonNull(objects, "objects");
        if (objects.isEmpty()) {
            return;
        }
        Map<SharedPartitionId, NavigableMap<Long, RemoteObjectIndex.RangeReference>> staged = mutableCopy(snapshot.byPartition);
        for (SharedObjectMetadata object : objects) {
            mergeObject(staged, Objects.requireNonNull(object, "object"));
        }
        persist(flatten(staged));
        snapshot = new Snapshot(staged);
    }

    private static void mergeObject(
        Map<SharedPartitionId, NavigableMap<Long, RemoteObjectIndex.RangeReference>> staged,
        SharedObjectMetadata object
    ) throws IOException {
        for (SharedObjectRange range : object.ranges()) {
            RemoteObjectIndex.RangeReference incoming = new RemoteObjectIndex.RangeReference(
                object.objectId(),
                object.objectSize(),
                object.objectChecksum(),
                range
            );
            NavigableMap<Long, RemoteObjectIndex.RangeReference> ranges = staged.computeIfAbsent(
                range.partition(), ignored -> new TreeMap<>());
            RemoteObjectIndex.RangeReference overlap = overlappingReference(ranges, range.offsets());
            if (overlap != null) {
                if (!sameLogicalRange(overlap.range(), range)) {
                    throw new IOException(
                        "Conflicting local remote checkpoint range: existing=" + overlap + ", incoming=" + incoming);
                }
                RemoteObjectIndex.RangeReference merged = mergeEquivalentReference(overlap, incoming);
                if (merged != overlap) {
                    ranges.put(range.offsets().startOffset(), merged);
                }
                continue;
            }
            ranges.put(range.offsets().startOffset(), incoming);
        }
    }

    private static RemoteObjectIndex.RangeReference mergeEquivalentReference(
        RemoteObjectIndex.RangeReference existing,
        RemoteObjectIndex.RangeReference incoming
    ) throws IOException {
        if (existing.objectId() != incoming.objectId()) {
            // Mirror RemoteObjectIndex's replay-order-independent read
            // selection. Kafka metadata remains the source of truth.
            return incoming.objectId() < existing.objectId() ? incoming : existing;
        }
        if (!existing.range().equals(incoming.range())) {
            throw new IOException(
                "Conflicting physical range for shared object " + existing.objectId() +
                    ": existing=" + existing.range() + ", incoming=" + incoming.range()
            );
        }
        if (existing.hasObjectDescriptor() && incoming.hasObjectDescriptor()) {
            if (existing.objectSize() != incoming.objectSize() ||
                existing.objectChecksum() != incoming.objectChecksum()) {
                throw new IOException("Conflicting descriptor for shared object " + existing.objectId());
            }
            return existing;
        }
        return !existing.hasObjectDescriptor() && incoming.hasObjectDescriptor() ? incoming : existing;
    }

    private Map<SharedPartitionId, NavigableMap<Long, RemoteObjectIndex.RangeReference>> load() throws IOException {
        if (!Files.exists(checkpoint)) {
            return new HashMap<>();
        }
        long fileSize = validateCheckpointFileSize();
        ByteBuffer bytes = readCheckpoint(fileSize);
        validateChecksum(bytes);
        Header header = readAndValidateHeader(bytes, fileSize);
        Map<SharedPartitionId, NavigableMap<Long, RemoteObjectIndex.RangeReference>> loaded =
            decodeEntries(bytes, header);
        consumeChecksum(bytes);
        return loaded;
    }

    private long validateCheckpointFileSize() throws IOException {
        long fileSize = Files.size(checkpoint);
        if (fileSize < HEADER_BYTES + CHECKSUM_BYTES || fileSize > Integer.MAX_VALUE) {
            throw new IOException("Invalid local remote checkpoint size " + fileSize);
        }
        return fileSize;
    }

    private ByteBuffer readCheckpoint(long fileSize) throws IOException {
        ByteBuffer bytes = ByteBuffer.allocate((int) fileSize).order(ByteOrder.BIG_ENDIAN);
        try (FileChannel channel = FileChannel.open(checkpoint, StandardOpenOption.READ)) {
            readFully(channel, bytes);
        }
        bytes.flip();
        return bytes;
    }

    private static void validateChecksum(ByteBuffer bytes) throws IOException {
        int storedChecksum = bytes.getInt(bytes.limit() - CHECKSUM_BYTES);
        ByteBuffer checksummed = bytes.duplicate();
        checksummed.limit(bytes.limit() - CHECKSUM_BYTES);
        if ((int) crc32c(checksummed) != storedChecksum) {
            throw new IOException("Local remote checkpoint checksum mismatch");
        }
    }

    private static Header readAndValidateHeader(ByteBuffer bytes, long fileSize) throws IOException {
        int magic = bytes.getInt();
        short version = bytes.getShort();
        short reserved = bytes.getShort();
        int count = bytes.getInt();
        validateHeaderFields(magic, version, reserved, count);
        validateExpectedSize(fileSize, count, entryBytes(version));
        return new Header(version, count);
    }

    private static void validateHeaderFields(int magic, short version, short reserved, int count) throws IOException {
        if (magic != MAGIC || (version != LEGACY_VERSION && version != VERSION) || reserved != 0 || count < 0) {
            throw new IOException("Invalid local remote checkpoint header");
        }
    }

    private static int entryBytes(short version) {
        return version == LEGACY_VERSION ? ENTRY_V1_BYTES : ENTRY_V2_BYTES;
    }

    private static void validateExpectedSize(long fileSize, int count, int entryBytes) throws IOException {
        long expectedSize = HEADER_BYTES + Math.multiplyExact((long) count, entryBytes) + CHECKSUM_BYTES;
        if (expectedSize != fileSize) {
            throw new IOException(
                "Local remote checkpoint length mismatch: expected=" + expectedSize + ", actual=" + fileSize);
        }
    }

    private static Map<SharedPartitionId, NavigableMap<Long, RemoteObjectIndex.RangeReference>> decodeEntries(
        ByteBuffer bytes,
        Header header
    ) throws IOException {
        Map<SharedPartitionId, NavigableMap<Long, RemoteObjectIndex.RangeReference>> loaded = new HashMap<>();
        for (int i = 0; i < header.count(); i++) {
            addDecodedReference(loaded, decode(bytes, header.version()));
        }
        return loaded;
    }

    private static void addDecodedReference(
        Map<SharedPartitionId, NavigableMap<Long, RemoteObjectIndex.RangeReference>> loaded,
        RemoteObjectIndex.RangeReference reference
    ) throws IOException {
        NavigableMap<Long, RemoteObjectIndex.RangeReference> ranges = loaded.computeIfAbsent(
            reference.range().partition(), ignored -> new TreeMap<>());
        if (overlappingReference(ranges, reference.range().offsets()) != null) {
            throw new IOException("Overlapping ranges in local remote checkpoint");
        }
        ranges.put(reference.range().offsets().startOffset(), reference);
    }

    private static void consumeChecksum(ByteBuffer bytes) throws IOException {
        bytes.position(bytes.position() + CHECKSUM_BYTES);
        if (bytes.hasRemaining()) {
            throw new IOException("Trailing bytes in local remote checkpoint");
        }
    }

    private void persist(List<RemoteObjectIndex.RangeReference> references) throws IOException {
        long totalBytes = HEADER_BYTES + Math.multiplyExact((long) references.size(), ENTRY_V2_BYTES) + CHECKSUM_BYTES;
        if (totalBytes > Integer.MAX_VALUE) {
            throw new IOException("Local remote checkpoint exceeds Java buffer limit: " + totalBytes);
        }
        ByteBuffer bytes = ByteBuffer.allocate((int) totalBytes).order(ByteOrder.BIG_ENDIAN);
        bytes.putInt(MAGIC).putShort(VERSION).putShort((short) 0).putInt(references.size());
        for (RemoteObjectIndex.RangeReference reference : references) {
            encode(bytes, reference);
        }
        ByteBuffer checksummed = bytes.duplicate();
        checksummed.flip();
        bytes.putInt((int) crc32c(checksummed));
        bytes.flip();

        Path temporary = directory.resolve(FILE_NAME + ".tmp");
        try (FileChannel channel = FileChannel.open(
            temporary,
            StandardOpenOption.CREATE,
            StandardOpenOption.TRUNCATE_EXISTING,
            StandardOpenOption.WRITE
        )) {
            writeFully(channel, bytes);
            channel.force(true);
        }
        try {
            Files.move(
                temporary,
                checkpoint,
                StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING
            );
        } catch (AtomicMoveNotSupportedException e) {
            Files.deleteIfExists(temporary);
            throw new IOException("WAL filesystem must support atomic remote-checkpoint replacement", e);
        }
        Utils.flushDir(directory.toAbsolutePath().normalize());
    }

    private static void encode(ByteBuffer bytes, RemoteObjectIndex.RangeReference reference) {
        SharedObjectRange range = reference.range();
        bytes.putLong(reference.objectId());
        bytes.putLong(reference.objectSize());
        bytes.putLong(reference.objectChecksum());
        bytes.putLong(range.partition().topicIdHigh());
        bytes.putLong(range.partition().topicIdLow());
        bytes.putInt(range.partition().partition());
        bytes.putInt(range.leaderEpoch());
        bytes.putLong(range.offsets().startOffset());
        bytes.putLong(range.offsets().endOffset());
        bytes.putLong(range.objectPosition());
        bytes.putInt(range.objectLength());
        bytes.putLong(range.checksum());
    }

    private static RemoteObjectIndex.RangeReference decode(ByteBuffer bytes, short version) throws IOException {
        try {
            long objectId = bytes.getLong();
            long objectSize = -1L;
            long objectChecksum = 0L;
            if (version == VERSION) {
                objectSize = bytes.getLong();
                objectChecksum = bytes.getLong();
            }
            SharedPartitionId partition = new SharedPartitionId(bytes.getLong(), bytes.getLong(), bytes.getInt());
            int leaderEpoch = bytes.getInt();
            OffsetRange offsets = new OffsetRange(bytes.getLong(), bytes.getLong());
            long objectPosition = bytes.getLong();
            int objectLength = bytes.getInt();
            long checksum = bytes.getLong();
            SharedObjectRange range = new SharedObjectRange(
                partition,
                offsets,
                leaderEpoch,
                objectPosition,
                objectLength,
                checksum
            );
            return version == LEGACY_VERSION
                ? new RemoteObjectIndex.RangeReference(objectId, range)
                : new RemoteObjectIndex.RangeReference(objectId, objectSize, objectChecksum, range);
        } catch (IllegalArgumentException | java.nio.BufferUnderflowException e) {
            throw new IOException("Invalid local remote checkpoint entry", e);
        }
    }

    private static Map<SharedPartitionId, NavigableMap<Long, RemoteObjectIndex.RangeReference>> mutableCopy(
        Map<SharedPartitionId, NavigableMap<Long, RemoteObjectIndex.RangeReference>> source
    ) {
        Map<SharedPartitionId, NavigableMap<Long, RemoteObjectIndex.RangeReference>> copy = new HashMap<>();
        source.forEach((partition, ranges) -> copy.put(partition, new TreeMap<>(ranges)));
        return copy;
    }

    private static Map<SharedPartitionId, NavigableMap<Long, RemoteObjectIndex.RangeReference>> immutable(
        Map<SharedPartitionId, NavigableMap<Long, RemoteObjectIndex.RangeReference>> source
    ) {
        Map<SharedPartitionId, NavigableMap<Long, RemoteObjectIndex.RangeReference>> copy = new HashMap<>();
        source.forEach((partition, ranges) -> copy.put(
            partition,
            java.util.Collections.unmodifiableNavigableMap(new TreeMap<>(ranges))
        ));
        return Map.copyOf(copy);
    }

    private static List<RemoteObjectIndex.RangeReference> flatten(
        Map<SharedPartitionId, ? extends NavigableMap<Long, RemoteObjectIndex.RangeReference>> source
    ) {
        List<RemoteObjectIndex.RangeReference> result = new ArrayList<>();
        source.values().forEach(ranges -> result.addAll(ranges.values()));
        result.sort(REFERENCE_ORDER);
        return List.copyOf(result);
    }

    private static RemoteObjectIndex.RangeReference overlappingReference(
        NavigableMap<Long, RemoteObjectIndex.RangeReference> ranges,
        OffsetRange incoming
    ) {
        Map.Entry<Long, RemoteObjectIndex.RangeReference> floor = ranges.floorEntry(incoming.startOffset());
        if (floor != null && overlaps(floor.getValue().range().offsets(), incoming)) {
            return floor.getValue();
        }
        Map.Entry<Long, RemoteObjectIndex.RangeReference> next = ranges.ceilingEntry(incoming.startOffset());
        if (next != null && overlaps(next.getValue().range().offsets(), incoming)) {
            return next.getValue();
        }
        return null;
    }

    private static boolean overlaps(OffsetRange left, OffsetRange right) {
        return left.startOffset() < right.endOffset() && right.startOffset() < left.endOffset();
    }

    private static boolean sameLogicalRange(SharedObjectRange left, SharedObjectRange right) {
        return left.offsets().equals(right.offsets()) &&
            left.checksum() == right.checksum() &&
            left.leaderEpoch() == right.leaderEpoch() &&
            left.objectLength() == right.objectLength();
    }

    private static void readFully(FileChannel channel, ByteBuffer target) throws IOException {
        while (target.hasRemaining()) {
            int read = channel.read(target);
            if (read < 0) {
                throw new IOException("Unexpected EOF reading local remote checkpoint");
            }
            if (read == 0) {
                Thread.yield();
            }
        }
    }

    private static void writeFully(FileChannel channel, ByteBuffer source) throws IOException {
        while (source.hasRemaining()) {
            int written = channel.write(source);
            if (written <= 0) {
                throw new IOException("Unable to make progress writing local remote checkpoint");
            }
        }
    }

    private static long crc32c(ByteBuffer data) {
        CRC32C crc = new CRC32C();
        crc.update(data.duplicate());
        return crc.getValue();
    }

    private static final Comparator<RemoteObjectIndex.RangeReference> REFERENCE_ORDER = Comparator
        .comparingLong((RemoteObjectIndex.RangeReference reference) -> reference.range().partition().topicIdHigh())
        .thenComparingLong(reference -> reference.range().partition().topicIdLow())
        .thenComparingInt(reference -> reference.range().partition().partition())
        .thenComparingLong(reference -> reference.range().offsets().startOffset());

    private record Header(short version, int count) {
    }
}
