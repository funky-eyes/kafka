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
package org.apache.kafka.storage.internals.shared.object;

import org.apache.kafka.storage.internals.shared.metadata.RemoteObjectIndex;
import org.apache.kafka.storage.internals.shared.metadata.SharedObjectRange;
import org.apache.kafka.storage.internals.shared.metadata.SharedPartitionId;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CancellationException;
import java.util.function.Supplier;
import java.util.zip.CRC32C;

public final class SharedObjectReader {
    static final int DEFAULT_INDEX_CACHE_ENTRIES = 1_024;
    static final long DEFAULT_DATA_BLOCK_CACHE_BYTES = 64L * 1024 * 1024;

    // Temporary read reuse is separate from the shared hot cache. Admission is
    // non-blocking and limits cache holders, not physical object-store GETs.
    private static final int REQUEST_CACHE_BYTES = 1024 * 1024;
    private static final int REQUEST_CACHE_SLOTS = 8;
    private static final int REQUEST_INDEX_MAX_BYTES = 64 * 1024;
    private static final int REQUEST_INDEX_MAX_ENTRIES = 1024;
    private static final int MIN_SEQUENTIAL_FETCH_BYTES = 64 * 1024;
    private static final int MAX_READ_AHEAD_BLOCKS = 2;
    private static final int MAX_TRACKED_PARTITIONS = 1024;
    private static final int MAX_READ_AHEAD_GETS = 4;
    private final LinkedHashMap<SharedPartitionId, FetchPosition> nextFetchOffsets = new LinkedHashMap<>();
    private final Semaphore readAheadSlots = new Semaphore(MAX_READ_AHEAD_GETS);
    private final Semaphore requestCacheSlots = new Semaphore(REQUEST_CACHE_SLOTS);
    private final ObjectStore objectStore;
    private final boolean ownsReadRanges;
    private final ActiveCommittedObjectReads physicalReads;
    private final RemoteObjectIndex remoteIndex;
    private final StreamObjectIndexReader indexReader;
    private final StreamObjectIndexCache indexCache;
    private final StreamObjectDataBlockCache dataBlockCache;

    public SharedObjectReader(ObjectStore objectStore, RemoteObjectIndex remoteIndex) {
        this(
            objectStore,
            remoteIndex,
            DEFAULT_INDEX_CACHE_ENTRIES,
            DEFAULT_DATA_BLOCK_CACHE_BYTES
        );
    }

    SharedObjectReader(ObjectStore objectStore, RemoteObjectIndex remoteIndex, int indexCacheEntries) {
        this(objectStore, remoteIndex, indexCacheEntries, DEFAULT_DATA_BLOCK_CACHE_BYTES);
    }

    public SharedObjectReader(
        ObjectStore objectStore,
        RemoteObjectIndex remoteIndex,
        int indexCacheEntries,
        long dataBlockCacheBytes
    ) {
        this(objectStore, remoteIndex, indexCacheEntries, dataBlockCacheBytes, new ActiveCommittedObjectReads());
    }

    SharedObjectReader(
        ObjectStore objectStore,
        RemoteObjectIndex remoteIndex,
        int indexCacheEntries,
        long dataBlockCacheBytes,
        ActiveCommittedObjectReads physicalReads
    ) {
        this.physicalReads = Objects.requireNonNull(physicalReads, "physicalReads");
        this.ownsReadRanges = Objects.requireNonNull(objectStore, "objectStore").ownsReadRanges();
        this.objectStore = physicalReads.trackingReaderStore(objectStore);
        this.remoteIndex = Objects.requireNonNull(remoteIndex, "remoteIndex");
        this.indexReader = new StreamObjectIndexReader(this.objectStore);
        this.indexCache = new StreamObjectIndexCache(indexCacheEntries);
        this.dataBlockCache = new StreamObjectDataBlockCache(dataBlockCacheBytes);
    }

    /**
     * Reads the complete Kafka RecordBatch containing {@code offset}.
     * A failed physical COMMITTED copy can be retried from one equivalent
     * copy, with independent index and CRC validation. This does not
     * promote a physical copy, affect Kafka ISR/HW, or permit object GC.
     */
    public CompletableFuture<Optional<ByteBuffer>> read(SharedPartitionId partition, long offset) {
        return read(partition, offset, null);
    }

    private record FetchPosition(long offset, int leaderEpoch) { }

    /**
     * After two adjacent remote Fetches, overlap the next Fetch with delivery of this one.
     * Only cached COMMITTED indexes can start I/O. Demand still acquires its own read lease.
     */
    public void completedRemoteFetch(SharedPartitionId partition, long first, long last, int epoch, int bytesRead) {
        if (last == Long.MAX_VALUE || bytesRead < MIN_SEQUENTIAL_FETCH_BYTES ||
            !dataBlockCache.canRetainReadAhead(REQUEST_CACHE_BYTES)) {
            return;
        }
        long next = last + 1;
        if (!continuesRemoteFetch(partition, first, next, epoch)) return;

        int remaining = Math.min(bytesRead, REQUEST_CACHE_BYTES);
        for (int issued = 0; issued < MAX_READ_AHEAD_BLOCKS && remaining > 0;) {
            var reference = remoteIndex.find(partition, next).orElse(null);
            var block = cachedReadAheadBlock(reference, next, epoch);
            if (block == null) return;
            if (block.offsets().startOffset() == next) {
                if (block.blockLength() > REQUEST_CACHE_BYTES || !readAheadSlots.tryAcquire()) return;
                prefetchForNextFetch(reference, block);
                remaining -= block.blockLength();
                issued++;
            } else if (next != last + 1) {
                // An overlapping descriptor from a different object is not a contiguous block boundary.
                return;
            }
            // The first lookup may land inside the block already returned to the caller.
            next = block.offsets().endOffset();
        }
    }

    private boolean continuesRemoteFetch(SharedPartitionId partition, long first, long next, int epoch) {
        synchronized (nextFetchOffsets) {
            FetchPosition previous = nextFetchOffsets.remove(partition);
            nextFetchOffsets.put(partition, new FetchPosition(next, epoch));
            if (nextFetchOffsets.size() > MAX_TRACKED_PARTITIONS) {
                nextFetchOffsets.remove(nextFetchOffsets.keySet().iterator().next());
            }
            return previous != null && previous.offset() == first && previous.leaderEpoch() == epoch;
        }
    }

    private StreamObjectFormat.DataBlockIndexEntry cachedReadAheadBlock(RemoteObjectIndex.RangeReference reference,
                                                                       long next, int epoch) {
        if (reference == null || !reference.hasObjectDescriptor() || reference.range().leaderEpoch() != epoch ||
            reference.range().offsets().startOffset() != next) {
            return null;
        }
        var index = indexCache.cached(reference);
        if (index.isEmpty() || index.get().entries().size() > REQUEST_INDEX_MAX_ENTRIES) return null;
        try {
            return findIndexedBlock(index.get(), reference.range());
        } catch (IOException invalidIndex) {
            // Demand can surface corruption and retry an equivalent COMMITTED copy.
            return null;
        }
    }

    private void prefetchForNextFetch(RemoteObjectIndex.RangeReference reference,
                                      StreamObjectFormat.DataBlockIndexEntry block) {
        boolean pending = false;
        try {
            var read = dataBlockCache.prefetch(reference, block, () -> loadDataBlock(reference, block), true);
            if (read != null) {
                read.completion().whenComplete((ignored, failure) -> {
                    read.release();
                    readAheadSlots.release();
                });
                pending = true;
            }
        } finally {
            if (!pending) readAheadSlots.release();
        }
    }

    int availableRequestCacheSlots() {
        return requestCacheSlots.availablePermits();
    }

    public ReadSession openReadSession() {
        return openReadSession(-1);
    }

    /** Allow one speculative DataBlock read within the already selected remote Fetch range. */
    public ReadSession openReadSession(long lastSelectedOffset) {
        return new ReadSession(this, requestCacheSlots.tryAcquire() ? requestCacheSlots : null, lastSelectedOffset);
    }

    /** A bounded, request-scoped block reuse cache; it never changes the configured shared cache. */
    public static final class ReadSession implements AutoCloseable {
        private final SharedObjectReader owner;
        private final Semaphore slots;
        private final StreamObjectDataBlockCache cache;
        private final long lastSelectedOffset;
        private CompletableFuture<?> inFlight = CompletableFuture.completedFuture(null);
        private IndexKey indexKey;
        private CompletableFuture<Optional<StreamObjectIndexReader.IndexSnapshot>> indexFuture;
        private StreamObjectDataBlockCache.Prefetch prefetched;
        private IdentityHashMap<StreamObjectDataBlockReader.DataBlockSnapshot, Boolean> returnedBlocks;
        private long retainedBytes;
        private boolean prefetchStarted;
        private boolean closed;

        private ReadSession(SharedObjectReader owner, Semaphore slots, long lastSelectedOffset) {
            this.owner = owner;
            this.slots = slots;
            this.cache = slots == null ? null : new StreamObjectDataBlockCache(REQUEST_CACHE_BYTES);
            this.lastSelectedOffset = lastSelectedOffset;
            if (lastSelectedOffset >= 0 && owner.ownsReadRanges) {
                returnedBlocks = new IdentityHashMap<>();
            }
        }

        private synchronized void recordReturnedBlock(StreamObjectDataBlockReader.DataBlockSnapshot block, int bytes) {
            if (returnedBlocks == null || closed || returnedBlocks.put(block, Boolean.TRUE) != null) return;
            retainedBytes += bytes;
            if (retainedBytes > 2L * REQUEST_CACHE_BYTES) returnedBlocks = null;
        }

        private synchronized void recordDirectRead() {
            returnedBlocks = null;
        }

        public synchronized boolean canReuseReturnedBatches(int selectedBytes) {
            return returnedBlocks != null && !returnedBlocks.isEmpty() && retainedBytes <= 2L * selectedBytes;
        }

        private synchronized void requireOpenOwner(SharedObjectReader reader) {
            if (owner != reader) {
                throw new IllegalArgumentException("read session belongs to another reader");
            }
            if (closed) {
                throw new IllegalStateException("read session is closed");
            }
        }

        private synchronized CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot> get(
            RemoteObjectIndex.RangeReference reference,
            StreamObjectFormat.DataBlockIndexEntry block,
            Supplier<CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot>> loader
        ) {
            if (closed) {
                return CompletableFuture.failedFuture(new IllegalStateException("read session is closed"));
            }
            CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot> result = cache == null
                ? loader.get() : cache.get(reference, block, loader);
            // Keep the cache permit until this block-loading future completes even if its
            // caller is interrupted. Physical GETs have separate lifetime tracking.
            inFlight = CompletableFuture.allOf(inFlight.handle((v, e) -> null), result.handle((v, e) -> null));
            return result;
        }

        private synchronized boolean canPrefetch(long nextOffset) {
            return !closed && slots != null && !prefetchStarted && nextOffset <= lastSelectedOffset;
        }

        private synchronized void prefetch(RemoteObjectIndex.RangeReference reference,
                                          StreamObjectFormat.DataBlockIndexEntry block) {
            if (!canPrefetch(block.offsets().startOffset()) || block.blockLength() > REQUEST_CACHE_BYTES) {
                return;
            }
            prefetchStarted = true;
            prefetched = owner.dataBlockCache.prefetch(reference, block, () -> owner.loadDataBlock(reference, block));
            if (prefetched != null) {
                inFlight = CompletableFuture.allOf(inFlight, prefetched.completion().handle((value, failure) -> null));
            }
        }

        private synchronized boolean isClosed() {
            return closed;
        }

        private synchronized CompletableFuture<Optional<StreamObjectIndexReader.IndexSnapshot>> index(
            RemoteObjectIndex.RangeReference reference,
            java.util.function.Supplier<CompletableFuture<Optional<StreamObjectIndexReader.IndexSnapshot>>> loader
        ) {
            if (closed) {
                return CompletableFuture.failedFuture(new IllegalStateException("read session is closed"));
            }
            if (slots == null) {
                return loader.get();
            }
            IndexKey key = IndexKey.from(reference);
            if (key.equals(indexKey) && indexFuture != null) {
                return indexFuture.thenApply(value -> value);
            }
            CompletableFuture<Optional<StreamObjectIndexReader.IndexSnapshot>> load = loader.get();
            indexKey = key;
            indexFuture = load;
            inFlight = CompletableFuture.allOf(inFlight.handle((v, e) -> null), load.handle((v, e) -> null));
            load.whenComplete((value, failure) -> {
                synchronized (ReadSession.this) {
                    if (indexFuture == load && (failure != null || value == null || value.isEmpty() ||
                        value.orElseThrow().footer().indexLength() > REQUEST_INDEX_MAX_BYTES ||
                        value.orElseThrow().entries().size() > REQUEST_INDEX_MAX_ENTRIES)) {
                        indexFuture = null;
                        indexKey = null;
                    }
                }
            });
            return load.thenApply(value -> value);
        }

        private record IndexKey(long objectId, long objectSize, long objectChecksum) {
            private static IndexKey from(RemoteObjectIndex.RangeReference reference) {
                return new IndexKey(reference.objectId(), reference.objectSize(), reference.objectChecksum());
            }
        }

        @Override
        public synchronized void close() {
            if (!closed) {
                closed = true;
                if (cache != null) {
                    cache.clear();
                }
                indexFuture = null;
                indexKey = null;
                if (slots != null) {
                    var held = prefetched;
                    prefetched = null;
                    inFlight.whenComplete((v, e) -> {
                        if (held != null) held.release();
                        slots.release();
                    });
                }
            }
        }
    }

    public CompletableFuture<Optional<ByteBuffer>> read(SharedPartitionId partition, long offset, ReadSession session) {
        Objects.requireNonNull(partition, "partition");
        if (session != null) {
            try {
                session.requireOpenOwner(this);
            } catch (IllegalArgumentException | IllegalStateException failure) {
                return CompletableFuture.failedFuture(failure);
            }
        }
        Optional<RemoteObjectIndex.RangeReference> reference = remoteIndex.find(partition, offset);
        if (reference.isEmpty()) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return readWithFallback(reference.get(), session);
    }

    /** Read only the exact logical batch selected by the caller, including its epoch and byte length. */
    public CompletableFuture<Optional<ByteBuffer>> readExact(SharedPartitionId partition, long firstOffset,
        long lastOffset, int leaderEpoch, int payloadLength, ReadSession session) {
        Objects.requireNonNull(partition, "partition");
        if (session != null) {
            try {
                session.requireOpenOwner(this);
            } catch (IllegalArgumentException | IllegalStateException failure) {
                return CompletableFuture.failedFuture(failure);
            }
        }
        Optional<RemoteObjectIndex.RangeReference> reference = remoteIndex.find(partition, firstOffset);
        if (reference.isEmpty()) return CompletableFuture.completedFuture(Optional.empty());
        SharedObjectRange range = reference.get().range();
        if (range.offsets().startOffset() != firstOffset || range.offsets().endOffset() - 1 != lastOffset ||
            range.leaderEpoch() != leaderEpoch || range.objectLength() != payloadLength) {
            return CompletableFuture.failedFuture(new IOException("Remote batch changed after selection at offset " + firstOffset));
        }
        return readWithFallback(reference.get(), session);
    }

    private CompletableFuture<Optional<ByteBuffer>> readWithFallback(RemoteObjectIndex.RangeReference ref,
                                                                     ReadSession session) {
        return readReference(ref, session).exceptionallyCompose(firstFailure -> {
            if (unwrapCompletion(firstFailure) instanceof CancellationException) {
                // Cancellation is a caller/lifecycle signal, not evidence of
                // physical object loss. Never start a second S3 read.
                return CompletableFuture.failedFuture(firstFailure);
            }
            Optional<RemoteObjectIndex.RangeReference> fallback = remoteIndex.findEquivalentAlternative(ref);
            if (fallback.isEmpty()) {
                return CompletableFuture.failedFuture(firstFailure);
            }
            RemoteObjectIndex.RangeReference alternate = fallback.get();
            return readReference(alternate, session).handle((bytes, secondFailure) -> {
                if (secondFailure != null) {
                    // Cancellation of alternate I/O is a lifecycle signal,
                    // not evidence that both COMMITTED copies are unreadable.
                    Throwable cause = unwrapCompletion(secondFailure);
                    if (cause instanceof CancellationException) {
                        throw new CompletionException(cause);
                    }
                    throw bothPhysicalCopiesFailed(ref, alternate, firstFailure, secondFailure);
                }
                return bytes;
            });
        });
    }

    private static CompletionException bothPhysicalCopiesFailed(
        RemoteObjectIndex.RangeReference primaryReference,
        RemoteObjectIndex.RangeReference alternateReference,
        Throwable firstFailure,
        Throwable secondFailure
    ) {
        Throwable primary = unwrapCompletion(firstFailure);
        Throwable secondary = unwrapCompletion(secondFailure);
        // A cached in-flight I/O failure can be shared by concurrent reads.
        // Never add suppressed exceptions to that shared Throwable: doing so
        // leaks diagnostic references across readers and failed attempts.
        IOException combined = new IOException(
            "Both COMMITTED physical copies unreadable for partition="
                + primaryReference.range().partition() + ", offsets="
                + primaryReference.range().offsets() + ", primaryObject="
                + primaryReference.objectId() + ", alternateObject="
                + alternateReference.objectId(),
            primary
        );
        if (primary != secondary) {
            combined.addSuppressed(secondary);
        }
        return new CompletionException(combined);
    }

    private static Throwable unwrapCompletion(Throwable error) {
        return error instanceof CompletionException && error.getCause() != null
            ? error.getCause() : error;
    }

    private CompletableFuture<Optional<ByteBuffer>> readReference(
        RemoteObjectIndex.RangeReference reference,
        ReadSession session
    ) {
        Optional<ActiveCommittedObjectReads.ReadLease> admitted =
            physicalReads.tryAcquireLogicalRead(reference.objectId());
        if (admitted.isEmpty()) {
            return CompletableFuture.failedFuture(new IllegalStateException(
                "COMMITTED physical object read is locally fenced: " + reference.objectId()
            ));
        }
        ActiveCommittedObjectReads.ReadLease lease = admitted.get();
        final CompletableFuture<Optional<ByteBuffer>> result;
        try {
            result = Objects.requireNonNull(
                reference.hasObjectDescriptor() ? readIndexed(reference, session) : readDirect(reference, session),
                "remote read returned null future"
            );
        } catch (Throwable failure) {
            lease.close();
            return CompletableFuture.failedFuture(failure);
        }
        // Complete the logical read only after the lease is released. An
        // enclosing cancellation does not cancel the underlying physical GET.
        return result.whenComplete((ignored, failure) -> lease.close());
    }

    private CompletableFuture<Optional<ByteBuffer>> readIndexed(RemoteObjectIndex.RangeReference reference, ReadSession session) {
        java.util.function.Supplier<CompletableFuture<Optional<StreamObjectIndexReader.IndexSnapshot>>> load =
            () -> indexCache.get(reference, indexReader);
        CompletableFuture<Optional<StreamObjectIndexReader.IndexSnapshot>> index = session == null
            ? load.get() : session.index(reference, load);
        return index.thenCompose(snapshot -> {
            if (snapshot.isEmpty()) {
                return readDirect(reference, session);
            }
            StreamObjectFormat.DataBlockIndexEntry block;
            try {
                block = findIndexedBlock(snapshot.get(), reference.range());
            } catch (IOException e) {
                return CompletableFuture.failedFuture(corruption(reference, e));
            }
            var result = readDataBlock(reference, block, session);
            long nextOffset = block.offsets().endOffset();
            if (session != null && !result.isDone() && session.canPrefetch(nextOffset)) {
                for (var next : snapshot.get().entries()) {
                    if (next.offsets().startOffset() == nextOffset && next.partition().equals(block.partition()) &&
                        next.leaderEpoch() == block.leaderEpoch()) {
                        session.prefetch(reference, next);
                        break;
                    }
                }
            }
            return result;
        });
    }

    private CompletableFuture<Optional<ByteBuffer>> readDataBlock(
        RemoteObjectIndex.RangeReference reference,
        StreamObjectFormat.DataBlockIndexEntry block,
        ReadSession session
    ) {
        Supplier<CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot>> physical =
            () -> loadDataBlock(reference, block);
        Supplier<CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot>> load =
            () -> dataBlockCache.get(reference, block, physical, failure -> {
                if (unwrapCompletion(failure) instanceof Error) return CompletableFuture.failedFuture(failure);
                if (session != null && session.isClosed()) {
                    return CompletableFuture.failedFuture(new CancellationException("Read session closed during prefetch"));
                }
                return dataBlockCache.get(reference, block, physical);
            });
        CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot> result = session == null
            ? load.get() : session.get(reference, block, load);
        return result.thenApply(snapshot -> {
            try {
                ByteBuffer batch = snapshot.batch(reference.range());
                if (session != null) session.recordReturnedBlock(snapshot, block.blockLength());
                return Optional.of(batch);
            } catch (IOException e) {
                throw new CompletionException(corruption(reference, e));
            }
        });
    }

    private CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot> loadDataBlock(
        RemoteObjectIndex.RangeReference reference,
        StreamObjectFormat.DataBlockIndexEntry block
    ) {
        return objectStore.rangeRead(reference.objectId(), block.blockPosition(), block.blockLength())
            .thenApply(bytes -> {
                if (bytes.remaining() != block.blockLength()) {
                    throw new CompletionException(corruption(
                        reference,
                        new IOException(
                            "Remote DataBlock length mismatch: expected=" + block.blockLength() +
                                ", actual=" + bytes.remaining()
                        )
                    ));
                }
                try {
                    return StreamObjectDataBlockReader.read(bytes, block);
                } catch (IOException e) {
                    throw new CompletionException(corruption(reference, e));
                }
            });
    }

    private CompletableFuture<Optional<ByteBuffer>> readDirect(RemoteObjectIndex.RangeReference reference, ReadSession session) {
        SharedObjectRange range = reference.range();
        CompletableFuture<ByteBuffer> bytesFuture;
        try {
            bytesFuture = Objects.requireNonNull(
                objectStore.rangeRead(reference.objectId(), range.objectPosition(), range.objectLength()),
                "ObjectStore returned null range future"
            );
        } catch (RuntimeException failure) {
            // Legacy/direct reads must not throw before the asynchronous
            // failure handler can select the other COMMITTED physical copy.
            return CompletableFuture.failedFuture(failure);
        }
        return bytesFuture.thenApply(bytes -> {
            if (bytes.remaining() != range.objectLength()) {
                throw new CompletionException(corruption(
                    reference,
                    new IOException(
                        "Remote batch length mismatch: expected=" + range.objectLength() +
                            ", actual=" + bytes.remaining()
                    )
                ));
            }
            long actualChecksum = crc32c(bytes);
            if (actualChecksum != range.checksum()) {
                throw new CompletionException(corruption(
                    reference,
                    new IOException(
                        "Remote batch checksum mismatch: expected=" + range.checksum() +
                            ", actual=" + actualChecksum
                    )
                ));
            }
            if (session != null) session.recordDirectRead();
            return Optional.of(bytes.asReadOnlyBuffer());
        });
    }

    private static StreamObjectFormat.DataBlockIndexEntry findIndexedBlock(
        StreamObjectIndexReader.IndexSnapshot snapshot,
        SharedObjectRange range
    ) throws IOException {
        StreamObjectFormat.DataBlockIndexEntry match = null;
        for (StreamObjectFormat.DataBlockIndexEntry entry : snapshot.entries()) {
            if (!entry.partition().equals(range.partition()) || entry.leaderEpoch() != range.leaderEpoch()) {
                continue;
            }
            if (entry.offsets().startOffset() <= range.offsets().startOffset() &&
                range.offsets().endOffset() <= entry.offsets().endOffset()) {
                if (match != null) {
                    throw new IOException("Remote batch maps to multiple indexed DataBlocks");
                }
                match = entry;
            }
        }
        if (match == null) {
            throw new IOException("Remote batch is not covered by the stream object index");
        }
        return match;
    }

    private static RemoteObjectCorruptionException corruption(
        RemoteObjectIndex.RangeReference reference,
        Throwable cause
    ) {
        if (cause instanceof RemoteObjectCorruptionException corruption) {
            return corruption;
        }
        return new RemoteObjectCorruptionException(
            "Remote stream object corruption: object=" + reference.objectId() +
                ", partition=" + reference.range().partition() +
                ", offsets=" + reference.range().offsets() +
                ": " + cause.getMessage(),
            cause
        );
    }

    private static long crc32c(ByteBuffer data) {
        CRC32C crc = new CRC32C();
        crc.update(data.duplicate());
        return crc.getValue();
    }
}
