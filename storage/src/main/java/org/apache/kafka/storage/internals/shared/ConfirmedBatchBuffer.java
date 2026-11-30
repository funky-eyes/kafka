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
    private final NavigableMap<Long, Entry> entries = new TreeMap<>();
    private final AtomicLong generation = new AtomicLong();
    private volatile long bytes;
    private long retiredBefore;

    ConfirmedBatchBuffer(int limit) {
        if (limit < 0) throw new IllegalArgumentException("Negative confirmed batch buffer limit");
        this.limit = limit;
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

    synchronized boolean retain(SharedPartitionId partition, WalLocation location, WalRecord record, long expectedGeneration) {
        long weight = weight(location);
        if (generation.get() != expectedGeneration || weight > limit || location.walOffset() < retiredBefore) {
            return false;
        }
        Entry prior = entries.put(location.walOffset(), new Entry(partition, location, record));
        bytes += prior == null ? weight : weight - weight(prior.location());
        while (bytes > limit) {
            removeFirst();
        }
        return true;
    }

    synchronized WalRecord get(SharedPartitionId partition, WalLocation location) {
        Entry entry = entries.get(location.walOffset());
        return entry != null && entry.partition().equals(partition) && entry.location().equals(location)
            ? entry.record() : null;
    }

    synchronized void retireBefore(long head) {
        retiredBefore = Math.max(retiredBefore, head);
        while (!entries.isEmpty() && entries.firstKey() < retiredBefore) {
            removeFirst();
        }
    }

    synchronized void clear() {
        generation.incrementAndGet();
        entries.clear();
        bytes = 0;
        retiredBefore = 0;
    }

    private void removeFirst() {
        bytes -= weight(entries.pollFirstEntry().getValue().location());
    }

    private static long weight(WalLocation location) {
        return (long) location.payloadLength() + ENTRY_OVERHEAD;
    }

    private record Entry(SharedPartitionId partition, WalLocation location, WalRecord record) { }
}
