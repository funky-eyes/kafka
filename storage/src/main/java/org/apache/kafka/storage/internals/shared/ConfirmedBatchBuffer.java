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

import org.apache.kafka.storage.internals.shared.metadata.SharedPartitionId;
import org.apache.kafka.storage.internals.shared.wal.WalLocation;
import org.apache.kafka.storage.internals.shared.wal.WalRecord;

import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Keeps the immutable bodies of recently confirmed appends available to Fetch and uploading.
 * Logical WAL addresses let a durable head advance release only the affected records.
 * Recovered records and cache misses remain backed by the WAL.
 */
final class ConfirmedBatchBuffer {
    private static final int ENTRY_OVERHEAD = 192;
    private final int limit;
    // Each address belongs to exactly one window. Leaders and unclassified appends
    // retain the original policy. Only explicitly identified followers get lower priority.
    private final Window preferred = new Window();
    private final Window followers = new Window();
    private final int followerTarget;
    private final AtomicLong generation = new AtomicLong();
    private volatile long bytes;
    private long retiredBefore;
    private long highestAddress = -1;

    ConfirmedBatchBuffer(int limit) {
        if (limit < 0) throw new IllegalArgumentException("Negative confirmed batch buffer limit");
        this.limit = limit;
        // Soft target under pressure only. Either window may use all idle capacity.
        this.followerTarget = limit / 4;
    }

    boolean enabled() {
        return limit > ENTRY_OVERHEAD;
    }

    long generation() {
        return generation.get();
    }

    long bytes() {
        return bytes;
    }

    synchronized long residentBytes(boolean follower) {
        return (follower ? followers : preferred).bytes;
    }

    synchronized long insertedBytes(boolean follower) {
        return (follower ? followers : preferred).insertedBytes;
    }

    synchronized long evictedBytes(boolean follower) {
        return (follower ? followers : preferred).evictedBytes;
    }

    // Avoid an index probe for a large follower body that cannot borrow enough idle space.
    // This is advisory: retain rechecks the budget after asynchronous completions.
    boolean canKeepFollower(WalLocation location) {
        long weight = weight(location);
        if (weight <= followerTarget) return true;
        synchronized (this) {
            return weight <= limit - preferred.bytes;
        }
    }

    synchronized boolean retain(SharedPartitionId partition, WalLocation location, WalRecord record,
                                long expectedGeneration, boolean follower) {
        long weight = weight(location);
        if (generation.get() != expectedGeneration || weight > limit || location.walOffset() < retiredBefore) {
            return false;
        }
        if (follower && weight > followerTarget && weight > limit - preferred.bytes) return false;
        Window window = follower ? followers : preferred;
        long address = location.walOffset();
        if (address <= highestAddress) {
            (follower ? preferred : followers).discard(address);
        } else {
            highestAddress = address;
        }
        Entry prior = window.entries.put(address, new Entry(partition, location, record));
        window.insertedBytes += weight;
        window.bytes += prior == null ? weight : weight - weight(prior.location());
        while (preferred.bytes + followers.bytes > limit) {
            // Rotate the follower tail within its soft target. An indivisible large
            // preferred entry may need part of that target to fit by itself.
            boolean evictFollower = followers.bytes > followerTarget ||
                (preferred.entries.size() == 1 && preferred.bytes > limit - followerTarget);
            (evictFollower ? followers : preferred).evictFirst();
        }
        bytes = preferred.bytes + followers.bytes;
        return true;
    }

    synchronized WalRecord get(SharedPartitionId partition, WalLocation location) {
        Entry entry = preferred.entries.get(location.walOffset());
        if (entry == null) entry = followers.entries.get(location.walOffset());
        return entry != null && entry.partition().equals(partition) && entry.location().equals(location)
            ? entry.record() : null;
    }

    synchronized void retireBefore(long head) {
        retiredBefore = Math.max(retiredBefore, head);
        preferred.retireBefore(retiredBefore);
        followers.retireBefore(retiredBefore);
        bytes = preferred.bytes + followers.bytes;
    }

    synchronized void clear() {
        generation.incrementAndGet();
        preferred.clear();
        followers.clear();
        bytes = 0;
        retiredBefore = 0;
        highestAddress = -1;
    }

    private static final class Window {
        private final NavigableMap<Long, Entry> entries = new TreeMap<>();
        private long bytes;
        private long insertedBytes;
        private long evictedBytes;

        private void discard(long address) {
            Entry previous = entries.remove(address);
            if (previous != null) bytes -= weight(previous.location());
        }

        private void evictFirst() {
            long removed = weight(entries.pollFirstEntry().getValue().location());
            bytes -= removed;
            evictedBytes += removed;
        }

        private void retireBefore(long head) {
            while (!entries.isEmpty() && entries.firstKey() < head) {
                bytes -= weight(entries.pollFirstEntry().getValue().location());
            }
        }

        private void clear() {
            entries.clear();
            bytes = 0;
        }
    }

    private static long weight(WalLocation location) {
        return (long) location.payloadLength() + ENTRY_OVERHEAD;
    }

    private record Entry(SharedPartitionId partition, WalLocation location, WalRecord record) { }
}
