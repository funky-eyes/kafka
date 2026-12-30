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

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

public interface SharedWal extends AutoCloseable {
    /**
     * Atomically admits and durably appends a logical group of WAL records.
     *
     * <p>The returned future completes only after every record in the group crosses the same durability barrier.
     * Implementations must never report a successful prefix of the group.</p>
     */
    CompletableFuture<List<WalAppendResult>> appendBatch(List<WalRecord> records);

    /** Reservation and recoverable durability are separate events. */
    record AppendSubmission(CompletableFuture<Void> reserved, CompletableFuture<List<WalAppendResult>> durable) { }

    default boolean supportsEarlyReservation() {
        return false;
    }

    /** Backends without an earlier reservation signal conservatively wait for durability. */
    default AppendSubmission submitBatch(List<WalRecord> records) {
        CompletableFuture<List<WalAppendResult>> durable = appendBatch(records);
        return new AppendSubmission(durable.thenApply(ignored -> null), durable);
    }

    default CompletableFuture<WalAppendResult> append(WalRecord record) {
        Objects.requireNonNull(record, "record");
        return appendBatch(List.of(record)).thenApply(results -> {
            // A successful future from a broken backend cannot silently
            // substitute the first result of an invalid append group.
            if (results == null || results.size() != 1 || results.get(0) == null) {
                throw new IllegalStateException("Single-record WAL append returned an invalid group result");
            }
            return results.get(0);
        });
    }

    WalRecord read(WalLocation location) throws IOException;

    /** Whether the backend permits a caller to retain and serve validated records. */
    default boolean supportsCachedRead() {
        return false;
    }

    /**
     * True only if each DATA record from read and readBatch owns an immutable, exact-sized
     * heap payload independent of the backend, its I/O buffers and every enclosing block.
     * This permits retaining cold reads without another copy or exposing a borrowed slice.
     */
    default boolean ownsExactReadPayloads() {
        return false;
    }

    /** Check backend lifecycle and failure fences before returning a cached record. */
    default void validateCachedRead() throws IOException {
    }

    default List<WalRecord> readBatch(List<WalLocation> locations) throws IOException {
        List<WalRecord> records = new ArrayList<>(locations.size());
        for (WalLocation location : locations) {
            records.add(read(location));
        }
        return List.copyOf(records);
    }

    void replay(WalReplayConsumer consumer) throws IOException;

    /**
     * Reclaims the complete safe local WAL prefix currently allowed by {@code policy}.
     */
    default long reclaim(WalReclaimPolicy policy) throws IOException {
        return reclaim(policy, Long.MAX_VALUE);
    }

    /**
     * Reclaims a contiguous local WAL prefix that is no longer required for recovery.
     *
     * <p>The public contract is expressed only in logical WAL order. An implementation may reclaim file extents,
     * circular slots, or other internal allocation units, but must preserve append-group atomicity and must never
     * reclaim a record for which {@code policy} returns false. The released byte count may exceed
     * {@code desiredBytes} because backend allocation units can be coarser than a logical record.</p>
     */
    default long reclaim(WalReclaimPolicy policy, long desiredBytes) throws IOException {
        Objects.requireNonNull(policy, "policy");
        if (desiredBytes <= 0) {
            throw new IllegalArgumentException("desiredBytes must be positive");
        }
        throw new UnsupportedOperationException("WAL implementation does not support reclamation");
    }

    /**
     * Exclusive logical WAL offset below which records are no longer locally readable.
     *
     * <p>The default {@code -1} means the implementation cannot expose a stable logical reclamation watermark and
     * callers must fall back to replay-based index reconstruction.</p>
     */
    default long reclaimedBeforeOffset() {
        long reclaimedExtent = reclaimedThroughSegmentId();
        return reclaimedExtent < 0 ? -1L : WalAppendResult.firstOffsetAfterExtent(reclaimedExtent);
    }

    /** Temporary migration bridge for the current rotating-file backend. */
    default long reclaimedThroughSegmentId() {
        return -1L;
    }

    long usedBytes();

    long capacityBytes();

    /**
     * Returns a point-in-time snapshot of WAL durability batching diagnostics.
     *
     * <p>The default is empty so portable or legacy WAL implementations do not need to expose backend-specific
     * batching details. Implementations must not mutate durability behavior merely to collect these counters.</p>
     */
    default WalDurabilityStats durabilityStats() {
        return WalDurabilityStats.EMPTY;
    }

    /** Completed physical block occupancy; an empty snapshot means this backend does not expose blocks. */
    default WalBlockStats blockStats() {
        return WalBlockStats.EMPTY;
    }

    /**
     * Cumulative queue and physical-write latency diagnostics. This does not
     * include Kafka replica acknowledgement latency.
     */
    default WalWriteLatencyStats writeLatencyStats() {
        return WalWriteLatencyStats.EMPTY;
    }

    @Override
    void close() throws IOException;
}
