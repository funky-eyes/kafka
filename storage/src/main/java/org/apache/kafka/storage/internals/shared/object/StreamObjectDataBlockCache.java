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

import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Byte-bounded LRU of verified immutable KSO2 DataBlocks.
 *
 * <p>Loads for the same immutable object/block descriptor are coalesced. Failed loads are removed immediately so a
 * transient object-store failure or corruption result cannot poison later reads. Entries larger than the complete
 * cache budget bypass the cache rather than evicting all useful blocks. A zero-byte budget disables caching.</p>
 *
 * <p>Consumers receive independent Futures: cancelling one caller does not cancel the shared
 * pending read or evict a valid immutable DataBlock for other readers.</p>
 */
final class StreamObjectDataBlockCache {
    private final long maxBytes;
    private final LinkedHashMap<Key, Entry> entries = new LinkedHashMap<>(16, 0.75f, true);
    // Physical reads remain discoverable even if the LRU evicts their entry. A session
    // may also pin its single speculative read until it closes and the transport settles.
    private final Map<Key, Entry> inFlight = new HashMap<>();
    private long cachedBytes;

    StreamObjectDataBlockCache(long maxBytes) {
        if (maxBytes < 0) {
            throw new IllegalArgumentException("maxBytes must not be negative");
        }
        this.maxBytes = maxBytes;
    }

    CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot> get(
        RemoteObjectIndex.RangeReference reference,
        StreamObjectFormat.DataBlockIndexEntry block,
        Supplier<CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot>> loader
    ) {
        return get(reference, block, loader, null);
    }

    CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot> get(
        RemoteObjectIndex.RangeReference reference,
        StreamObjectFormat.DataBlockIndexEntry block,
        Supplier<CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot>> loader,
        Function<Throwable, CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot>> retryPrefetch
    ) {
        Key key = Key.from(reference, block);
        Entry entry;
        boolean start = false;
        synchronized (this) {
            entry = entries.get(key);
            if (entry == null) {
                entry = inFlight.get(key);
                if (entry == null) {
                    entry = new Entry(new CompletableFuture<>(), block.blockLength(), false);
                    inFlight.put(key, entry);
                    start = true;
                }
                if (entry.bytes() <= maxBytes) {
                    entries.put(key, entry);
                    cachedBytes += entry.bytes();
                    evictIfNeeded();
                }
            }
        }
        if (start) {
            startLoad(key, entry, loader);
        }
        if (entry.speculative() && retryPrefetch != null) {
            return entry.future().exceptionallyCompose(retryPrefetch);
        }
        return callerView(entry.future());
    }

    boolean canRetainReadAhead(int bytes) {
        return bytes <= maxBytes;
    }

    /** Request-local prefetch remains joinable until its session releases it. */
    Prefetch prefetch(
        RemoteObjectIndex.RangeReference reference,
        StreamObjectFormat.DataBlockIndexEntry block,
        Supplier<CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot>> loader
    ) {
        return prefetch(reference, block, loader, false);
    }

    Prefetch prefetch(RemoteObjectIndex.RangeReference reference, StreamObjectFormat.DataBlockIndexEntry block,
                      Supplier<CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot>> loader,
                      boolean retainForNextFetch) {
        Key key = Key.from(reference, block);
        Entry entry;
        synchronized (this) {
            if ((retainForNextFetch && !canRetainReadAhead(block.blockLength())) ||
                entries.containsKey(key) || inFlight.containsKey(key)) {
                return null;
            }
            entry = new Entry(new CompletableFuture<>(), block.blockLength(), true);
            inFlight.put(key, entry);
            if (retainForNextFetch) {
                entries.put(key, entry);
                cachedBytes += entry.bytes();
                evictIfNeeded();
            }
        }
        startLoad(key, entry, loader);
        return new Prefetch(key, entry);
    }

    private void startLoad(Key key, Entry entry,
                           Supplier<CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot>> loader) {
        load(loader).whenComplete((snapshot, failure) -> {
            Throwable error = failure;
            if (snapshot == null && error == null) {
                error = new NullPointerException("loader returned null snapshot");
            }
            synchronized (this) {
                if (!entry.speculative() || error != null) {
                    inFlight.remove(key, entry);
                }
                if (error != null && entries.remove(key, entry)) {
                    cachedBytes -= entry.bytes();
                }
            }
            // Remove failures before notifying waiters, which may immediately retry.
            if (error == null) {
                entry.future().complete(snapshot);
            } else {
                entry.future().completeExceptionally(error);
            }
        });
    }

    final class Prefetch {
        private final Key key;
        private final Entry entry;

        private Prefetch(Key key, Entry entry) {
            this.key = key;
            this.entry = entry;
        }

        CompletableFuture<?> completion() {
            return entry.future();
        }

        // The holder releases after outstanding I/O completes.
        void release() {
            synchronized (StreamObjectDataBlockCache.this) {
                inFlight.remove(key, entry);
            }
        }
    }

    /** Keep callers' cancellation independent from the shared in-flight loader. */
    private static <T> CompletableFuture<T> callerView(CompletableFuture<T> shared) {
        return shared.thenApply(value -> value);
    }

    synchronized void clear() {
        entries.clear();
        cachedBytes = 0;
    }

    synchronized int size() {
        return entries.size();
    }

    synchronized long cachedBytes() {
        return cachedBytes;
    }

    private static CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot> load(
        Supplier<CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot>> loader
    ) {
        try {
            return Objects.requireNonNull(loader.get(), "loader returned null future");
        } catch (Throwable error) {
            return CompletableFuture.failedFuture(error);
        }
    }

    private void evictIfNeeded() {
        while (cachedBytes > maxBytes) {
            Iterator<Map.Entry<Key, Entry>> iterator = entries.entrySet().iterator();
            Map.Entry<Key, Entry> eldest = iterator.next();
            cachedBytes -= eldest.getValue().bytes();
            iterator.remove();
        }
    }

    private record Entry(
        CompletableFuture<StreamObjectDataBlockReader.DataBlockSnapshot> future,
        int bytes,
        boolean speculative
    ) {
        private Entry {
            Objects.requireNonNull(future, "future");
        }
    }

    private record Key(
        long objectId,
        long objectSize,
        long objectChecksum,
        StreamObjectFormat.DataBlockIndexEntry block
    ) {
        private static Key from(
            RemoteObjectIndex.RangeReference reference,
            StreamObjectFormat.DataBlockIndexEntry block
        ) {
            return new Key(
                reference.objectId(),
                reference.objectSize(),
                reference.objectChecksum(),
                block
            );
        }
    }
}
