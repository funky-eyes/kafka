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

import org.apache.kafka.common.utils.Utils;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongConsumer;

/** Experimental SharedWal implementation. No automatic migration or legacy-writer fencing. */
public final class CoordinatedRingWalAdapter implements SharedWal {
    public static final int METADATA_BYTES = 3 * 4096;
    public static final int BANKED_METADATA_BYTES = 6 * 4096;
    public static final int MAX_BLOCK_BYTES = AlignedWalBlockCodec.MAX_BLOCK_BYTES;
    record BlockMetrics(long blocks, long groups, long bytes, long maxGroupsPerBlock) { }
    private static final int ALIGNMENT = 4096;
    // A follower fetcher waits for durability before processing its next partition.
    // Keep a short opportunity to coalesce, but never extend the configured linger.
    private static final long FOLLOWER_LINGER_NANOS = TimeUnit.MICROSECONDS.toNanos(250);

    private record Request(List<WalRecord> records, int bytes, CompletableFuture<Void> reserved,
                           CompletableFuture<List<WalAppendResult>> result) { }

    private static final class OpenBlock {
        private final ParallelRingBlockWriter.OpenSubmission reservation;
        private final List<Request> requests = new ArrayList<>();
        private int bytes = AlignedWalBlockCodec.HEADER_BYTES;
        private int reservedBytes;
        private final long openedNanos = System.nanoTime();
        private long sealedNanos;
        private boolean followerWaiting;

        private OpenBlock(ParallelRingBlockWriter.OpenSubmission reservation, int reservedBytes) {
            this.reservation = reservation;
            this.reservedBytes = reservedBytes;
        }
    }

    /** Only the assembler can snapshot a sealed reservation and its already validated requests. */
    static final class SealedBlock {
        final ParallelRingBlockWriter.OpenSubmission reservation;
        final int encodedBytes;
        final List<List<WalRecord>> groups;

        private SealedBlock(OpenBlock block) {
            reservation = block.reservation;
            encodedBytes = block.bytes;
            // prepareRequest froze each inner list before computing its contribution to block.bytes.
            if (block.requests.size() == 1) {
                groups = List.of(block.requests.get(0).records());
            } else {
                List<List<WalRecord>> snapshot = new ArrayList<>(block.requests.size());
                for (Request request : block.requests) snapshot.add(request.records());
                groups = Collections.unmodifiableList(snapshot);
            }
        }
    }

    private final ReentrantLock lock = new ReentrantLock();
    // The assembler is the only waiter. Both the block state and its deadline change under lock.
    private final Condition blockChanged = lock.newCondition();
    private final WalIoBackend.Handle handle;
    private final WalIoBackend backend;
    private final RingWalOwnership ownership;
    private final BlockRingAllocator allocator;
    private final BlockRingCheckpoint checkpoint;
    private final RingBlockCommitCoordinator coordinator;
    private final long capacity;
    private final int maxBlock;
    private final long lingerNanos;
    private final int maxAdmissionGroups;
    private final long maxAdmissionBytes;
    private final ArrayDeque<OpenBlock> sealedBlocks = new ArrayDeque<>();
    // Completions return the same Request instances. Avoid hashing every group's records under the admission lock.
    private final Set<Request> outstanding = Collections.newSetFromMap(new IdentityHashMap<>());
    private final CompletableFuture<Void> closed = new CompletableFuture<>();
    private final Thread assembler;
    private final WalPipelineMetrics pipelineMetrics;
    private OpenBlock activeBlock;
    private long outstandingBytes;
    private long blocks;
    private long groups;
    private long bytes;
    private long maxGroups;
    private boolean closing;
    private Throwable failure;

    public static CoordinatedRingWalAdapter create(
            Path path, WalIoBackend backend, long capacity, int maxBlock, long lingerNanos)
            throws IOException {
        return create(path, backend, capacity, maxBlock, lingerNanos, 1024, 64L * 1024 * 1024);
    }

    public static CoordinatedRingWalAdapter create(
            Path path, WalIoBackend backend, long capacity, int maxBlock, long lingerNanos,
            int maxAdmissionGroups, long maxAdmissionBytes) throws IOException {
        return create(path, backend, capacity, maxBlock, lingerNanos, maxAdmissionGroups, maxAdmissionBytes,
            BlockRingCheckpoint.Layout.LEGACY);
    }

    public static CoordinatedRingWalAdapter createWithBankedCheckpoints(
            Path path, WalIoBackend backend, long capacity, int maxBlock, long lingerNanos,
            int maxAdmissionGroups, long maxAdmissionBytes) throws IOException {
        return create(path, backend, capacity, maxBlock, lingerNanos, maxAdmissionGroups, maxAdmissionBytes,
            BlockRingCheckpoint.Layout.BANKED);
    }

    private static CoordinatedRingWalAdapter create(
            Path path, WalIoBackend backend, long capacity, int maxBlock, long lingerNanos,
            int maxAdmissionGroups, long maxAdmissionBytes, BlockRingCheckpoint.Layout layout) throws IOException {
        validateConfiguration(capacity, maxBlock, lingerNanos);
        validateAdmission(maxAdmissionGroups, maxAdmissionBytes);
        if (!backend.supportsPreallocation()) throw new IOException("WAL backend requires preallocation");
        RingWalOwnership ownership = RingWalOwnership.acquire(path);
        WalIoBackend.Handle handle = null;
        UUID incarnation = UUID.randomUUID();
        Path stage = path.resolveSibling(path.getFileName() + ".initializing-" + incarnation);
        boolean published = false;
        try {
            handle = backend.create(stage);
            long size = Math.addExact(layout.metadataBytes(ALIGNMENT), capacity);
            handle.preallocate(size);
            handle.force();
            var checkpoint = BlockRingCheckpoint.initialize(handle, ALIGNMENT, capacity,
                incarnation.getMostSignificantBits(), incarnation.getLeastSignificantBits());
            Files.createLink(path, stage);
            published = true;
            flushParent(path);
            Files.delete(stage);
            flushParent(path);
            return new CoordinatedRingWalAdapter(
                    handle,
                    backend,
                    ownership,
                    capacity,
                    maxBlock,
                    lingerNanos,
                    maxAdmissionGroups,
                    maxAdmissionBytes,
                    checkpoint,
                    new BlockRingRecovery.Scan(List.of(), -1));
        } catch (Throwable t) {
            try {
                if (handle != null) handle.close();
            } catch (Throwable close) {
                t.addSuppressed(close);
            }
            if (!published) {
                try {
                    Files.deleteIfExists(stage);
                } catch (Throwable cleanup) {
                    t.addSuppressed(cleanup);
                }
            }
            try {
                ownership.close();
            } catch (Throwable close) {
                t.addSuppressed(close);
            }
            throw t;
        }
    }

    public static CoordinatedRingWalAdapter reopen(
            Path path, WalIoBackend backend, long capacity, int maxBlock, long lingerNanos)
            throws IOException {
        return reopen(path, backend, capacity, maxBlock, lingerNanos, 1024, 64L * 1024 * 1024);
    }

    public static CoordinatedRingWalAdapter reopen(
            Path path, WalIoBackend backend, long capacity, int maxBlock, long lingerNanos,
            int maxAdmissionGroups, long maxAdmissionBytes) throws IOException {
        validateConfiguration(capacity, maxBlock, lingerNanos);
        return reopen(path, backend, maxBlock, lingerNanos, maxAdmissionGroups, maxAdmissionBytes,
            handle -> BlockRingCheckpoint.open(handle, ALIGNMENT, capacity));
    }

    public static CoordinatedRingWalAdapter reopenByFileSize(
            Path path, WalIoBackend backend, long fileSize, long lingerNanos,
            int maxAdmissionGroups, long maxAdmissionBytes) throws IOException {
        return reopen(path, backend, MAX_BLOCK_BYTES, lingerNanos, maxAdmissionGroups, maxAdmissionBytes,
            handle -> BlockRingCheckpoint.openByFileSize(handle, ALIGNMENT, fileSize));
    }

    @FunctionalInterface
    private interface CheckpointOpener {
        BlockRingCheckpoint.Opened open(WalIoBackend.Handle handle) throws IOException;
    }

    private static CoordinatedRingWalAdapter reopen(
            Path path, WalIoBackend backend, int maxBlock, long lingerNanos,
            int maxAdmissionGroups, long maxAdmissionBytes, CheckpointOpener opener) throws IOException {
        validateAdmission(maxAdmissionGroups, maxAdmissionBytes);
        RingWalOwnership ownership = RingWalOwnership.acquire(path);
        WalIoBackend.Handle handle = null;
        try {
            flushParent(path);
            handle = backend.reopen(path);
            var opened = opener.open(handle);
            long recoveredCapacity = opened.checkpoint().capacity();
            return new CoordinatedRingWalAdapter(
                    handle, backend, ownership, recoveredCapacity, (int) Math.min(recoveredCapacity, maxBlock), lingerNanos,
                    maxAdmissionGroups, maxAdmissionBytes, opened.checkpoint(), opened.scan());
        } catch (Throwable t) {
            try {
                if (handle != null) handle.close();
            } catch (Throwable close) {
                t.addSuppressed(close);
            }
            try {
                ownership.close();
            } catch (Throwable close) {
                t.addSuppressed(close);
            }
            throw t;
        }
    }

    private CoordinatedRingWalAdapter(
            WalIoBackend.Handle handle,
            WalIoBackend backend,
            RingWalOwnership ownership,
            long capacity,
            int maxBlock,
            long lingerNanos,
            int maxAdmissionGroups,
            long maxAdmissionBytes,
            BlockRingCheckpoint checkpoint,
            BlockRingRecovery.Scan scan)
            throws IOException {
        if (lingerNanos < 0) throw new IllegalArgumentException("Invalid linger");
        this.handle = handle;
        this.backend = backend;
        this.ownership = ownership;
        this.capacity = capacity;
        this.maxBlock = maxBlock;
        this.lingerNanos = lingerNanos;
        this.maxAdmissionGroups = maxAdmissionGroups;
        this.maxAdmissionBytes = maxAdmissionBytes;
        this.checkpoint = checkpoint;
        var state = checkpoint.current();
        this.allocator =
                BlockRingAllocator.recover(capacity, ALIGNMENT, state.head(), state.tail(), scan);
        var identity = checkpoint.identity();
        var writer =
                new ParallelRingBlockWriter(
                        handle, allocator, checkpoint.metadataBytes(), capacity, ALIGNMENT,
                        identity.high(), identity.low(), 4, 128);
        this.pipelineMetrics = writer.pipelineMetrics;
        this.coordinator =
                new RingBlockCommitCoordinator(
                        allocator,
                        checkpoint,
                        writer,
                        handle,
                        checkpoint.metadataBytes(),
                        scan,
                        ALIGNMENT,
                        maxBlock,
                        identity.high(),
                        identity.low());
        this.assembler = new Thread(this::assemble, "parallel-block-wal-assembler");
        assembler.start();
    }

    private static void flushParent(Path path) throws IOException {
        Path parent = path.toAbsolutePath().normalize().getParent();
        if (parent == null) throw new IOException("WAL path has no parent");
        Utils.flushDir(parent);
    }

    private static void validateConfiguration(long capacity, int maxBlock, long lingerNanos) {
        if (capacity <= 0 || capacity % ALIGNMENT != 0 || capacity > Long.MAX_VALUE - 3L * ALIGNMENT)
            throw new IllegalArgumentException("Invalid ring capacity");
        if (maxBlock < ALIGNMENT || maxBlock % ALIGNMENT != 0 || maxBlock > AlignedWalBlockCodec.MAX_BLOCK_BYTES ||
            maxBlock > capacity || lingerNanos < 0) throw new IllegalArgumentException("Invalid block configuration");
    }

    private static void validateAdmission(int groups, long bytes) {
        if (groups <= 0 || bytes <= 0) throw new IllegalArgumentException("Invalid WAL admission limits");
    }

    @Override
    public CompletableFuture<List<WalAppendResult>> appendBatch(List<WalRecord> input) {
        return admitBatch(input, null);
    }

    @Override
    public boolean supportsEarlyReservation() {
        return true;
    }

    @Override
    public AppendSubmission submitBatch(List<WalRecord> input) {
        CompletableFuture<Void> reserved = new CompletableFuture<>();
        var durable = admitBatch(input, reserved);
        // Admission has settled before returning. The adapter never reads this outcome again.
        return new AppendSubmission(reserved, durable);
    }

    // A durable-only caller uses the same reservation, queue and completion path without an admission signal.
    private CompletableFuture<List<WalAppendResult>> admitBatch(List<WalRecord> input, CompletableFuture<Void> reserved) {
        Objects.requireNonNull(input, "records");
        final Request request;
        try {
            request = prepareRequest(input, reserved);
        } catch (Throwable error) {
            return failedSubmission(reserved, error);
        }
        Throwable rejected = null;
        boolean expedite = lingerNanos > FOLLOWER_LINGER_NANOS && WalAppendContext.isFollower();
        long lockStart = System.nanoTime();
        lock.lock();
        long lockWait = System.nanoTime() - lockStart;
        try {
            if (closing || failure != null)
                return failedSubmission(reserved, new IOException("WAL closed", failure));
            if (outstanding.size() >= maxAdmissionGroups || request.bytes() > maxAdmissionBytes - outstandingBytes)
                return failedSubmission(reserved, new WalCapacityExceededException("WAL queue full"));
            OpenBlock previous = activeBlock;
            try {
                reserveFor(request);
            } catch (IOException error) {
                rejected = normalize(error);
            }
            boolean shortened = false;
            if (rejected == null) {
                outstanding.add(request);
                outstandingBytes += request.bytes();
                if (expedite && !activeBlock.followerWaiting) {
                    activeBlock.followerWaiting = true;
                    shortened = true;
                }
            }
            // Wake once for a shorter deadline, or for a new/sealed/full block. Sealing can succeed
            // even if the subsequent reservation is rejected.
            if (shortened || previous != activeBlock || (activeBlock != null && activeBlockIsFull())) blockChanged.signal();
        } finally {
            lock.unlock();
            pipelineMetrics.record(WalPipelineMetrics.Stage.ADMISSION_LOCK, lockWait);
        }
        if (rejected != null) {
            if (!(rejected instanceof WalCapacityExceededException)) fail(rejected);
            return failedSubmission(reserved, rejected);
        }
        pipelineMetrics.increment(WalPipelineMetrics.Event.ADMITTED);
        // fail() can win between releasing the lock and publishing admission. Preserve that outcome.
        if (reserved != null) reserved.complete(null);
        return request.result().copy();
    }

    private Request prepareRequest(List<WalRecord> input, CompletableFuture<Void> reserved) throws IOException {
        List<WalRecord> records = List.copyOf(input);
        if (records.isEmpty()) throw new IllegalArgumentException("Empty WAL group");
        long size = WalRecordCodec.HEADER_BYTES;
        for (WalRecord record : records) {
            if (record.type() == WalRecordType.GROUP_COMMIT) throw new IllegalArgumentException("Internal record");
            size = Math.addExact(size, WalRecordCodec.encodedLength(record));
        }
        if (size + AlignedWalBlockCodec.HEADER_BYTES > maxBlock)
            throw new WalCapacityExceededException("WAL group exceeds block limit");
        return new Request(records, Math.toIntExact(size), reserved, new CompletableFuture<>());
    }

    /** Caller holds the admission lock; every accepted group owns its aligned ring space. */
    private void reserveFor(Request request) throws IOException {
        if (activeBlock != null) {
            coordinator.checkAdmission();
            long nextBytes = (long) activeBlock.bytes + request.bytes();
            if (nextBytes <= maxBlock) {
                try {
                    int nextLength = alignedLength(nextBytes);
                    if (nextLength > activeBlock.reservedBytes) {
                        pipelineMetrics.increment(WalPipelineMetrics.Event.GROW);
                        // checkAdmission above fences failures. The aligned length is bounded by
                        // maxBlock and this lock owns the sole open tail through sealing.
                        if (!checkpoint.banked() || !activeBlock.reservation.tryGrowWithinGrant(nextLength)) {
                            pipelineMetrics.increment(WalPipelineMetrics.Event.LOCKED_GROW);
                            coordinator.growOpen(activeBlock.reservation, nextLength);
                        }
                        activeBlock.reservedBytes = nextLength;
                    }
                    activeBlock.requests.add(request);
                    activeBlock.bytes = (int) nextBytes;
                    return;
                } catch (BlockRingAllocator.CapacityException full) {
                    // The open block cannot grow across the physical end or
                    // beyond capacity. Seal it before trying a new block.
                }
            }
            sealActive();
        }
        int length = alignedLength((long) AlignedWalBlockCodec.HEADER_BYTES + request.bytes());
        var reservation = coordinator.reserveOpen(length);
        activeBlock = new OpenBlock(reservation, length);
        pipelineMetrics.increment(WalPipelineMetrics.Event.OPEN);
        activeBlock.requests.add(request);
        activeBlock.bytes += request.bytes();
    }

    private int alignedLength(long bytes) {
        return Math.toIntExact(((bytes + ALIGNMENT - 1) / ALIGNMENT) * ALIGNMENT);
    }

    private void sealActive() throws IOException {
        coordinator.sealOpen(activeBlock.reservation);
        activeBlock.sealedNanos = System.nanoTime();
        sealedBlocks.addLast(activeBlock);
        activeBlock = null;
    }

    private CompletableFuture<List<WalAppendResult>> failedSubmission(CompletableFuture<Void> reserved, Throwable error) {
        pipelineMetrics.increment(WalPipelineMetrics.Event.REJECTED);
        if (reserved != null) reserved.completeExceptionally(error);
        return CompletableFuture.failedFuture(error);
    }

    private void assemble() {
        try {
            while (true) {
                OpenBlock block = awaitBlock();
                if (block == null) return;
                pipelineMetrics.record(WalPipelineMetrics.Stage.OPEN_TO_SEAL, block.sealedNanos - block.openedNanos);
                pipelineMetrics.record(WalPipelineMetrics.Stage.SEALED_WAIT, System.nanoTime() - block.sealedNanos);
                var completion = coordinator.submitOpen(new SealedBlock(block));
                completion.whenComplete((results, error) -> complete(block, results, error));
            }
        } catch (Throwable t) {
            fail(t);
        }
    }

    private OpenBlock awaitBlock() throws InterruptedException, IOException {
        lock.lock();
        try {
            while (sealedBlocks.isEmpty() && activeBlock == null && !closing && failure == null) blockChanged.await();
            if (failure != null || closing && sealedBlocks.isEmpty() && activeBlock == null) return null;
            if (!sealedBlocks.isEmpty()) return sealedBlocks.removeFirst();
            pipelineMetrics.record(WalPipelineMetrics.Stage.ASSEMBLER_DELAY, System.nanoTime() - activeBlock.openedNanos);
            waitForActiveBlock();
            if (failure != null) return null;
            if (sealedBlocks.isEmpty()) sealActive();
            return sealedBlocks.removeFirst();
        } finally {
            lock.unlock();
        }
    }

    private boolean activeBlockIsFull() {
        return activeBlock.requests.size() >= maxAdmissionGroups || activeBlock.bytes >= maxBlock;
    }

    static long remainingLingerNanos(long configured, long opened, long now, boolean followerWaiting) {
        long budget = followerWaiting ? Math.min(configured, FOLLOWER_LINGER_NANOS) : configured;
        // Subtract timestamps before comparing, including when nanoTime wraps around.
        return Math.max(0L, budget - (now - opened));
    }

    /** The first reservation starts the budget. Neither scheduling delays nor wakeups restart it. */
    private void waitForActiveBlock() throws InterruptedException {
        while (!closing && failure == null && sealedBlocks.isEmpty() && !activeBlockIsFull()) {
            if (!awaitLinger(blockChanged, lingerNanos, activeBlock.openedNanos, System.nanoTime(),
                    activeBlock.followerWaiting)) return;
        }
    }

    static boolean awaitLinger(Condition changed, long configured, long opened, long now, boolean followerWaiting)
            throws InterruptedException {
        long remaining = remainingLingerNanos(configured, opened, now, followerWaiting);
        if (remaining <= 0) return false;
        // Object.wait rounds a fractional millisecond up. Keep the remaining sub-millisecond budget.
        changed.awaitNanos(remaining);
        return true;
    }

    private void complete(
            OpenBlock block, List<List<WalAppendResult>> results, Throwable error) {
        List<Request> batch = block.requests;
        Throwable cause = normalize(error);
        if (cause != null && !(cause instanceof WalCapacityExceededException)) {
            fail(cause);
            return;
        }
        lock.lock();
        try {
            if (failure != null) cause = failure;
            for (Request request : batch) {
                if (outstanding.remove(request)) outstandingBytes -= request.bytes();
            }
            if (cause == null) {
                blocks++;
                groups += batch.size();
                maxGroups = Math.max(maxGroups, batch.size());
                // The sealed length excludes padding but includes one commit marker per group.
                bytes += block.bytes - AlignedWalBlockCodec.HEADER_BYTES - (long) batch.size() * WalRecordCodec.HEADER_BYTES;
            }
        } finally {
            lock.unlock();
        }
        for (int i = 0; i < batch.size(); i++) {
            if (cause == null) batch.get(i).result().complete(results.get(i));
            else if (batch.get(i).result().completeExceptionally(cause))
                pipelineMetrics.increment(WalPipelineMetrics.Event.FAILED);
        }
    }

    private static Throwable normalize(Throwable error) {
        Throwable cause = error;
        while (cause instanceof CompletionException && cause.getCause() != null)
            cause = cause.getCause();
        if (cause instanceof BlockRingAllocator.CapacityException
                || cause instanceof ParallelRingBlockWriter.BusyException)
            return new WalCapacityExceededException(cause.getMessage());
        return cause;
    }

    private void fail(Throwable error) {
        List<Request> failed;
        lock.lock();
        try {
            if (failure != null) return;
            failure = error;
            failed = List.copyOf(outstanding);
            outstanding.clear();
            outstandingBytes = 0;
            sealedBlocks.clear();
            activeBlock = null;
            blockChanged.signal();
        } finally {
            lock.unlock();
        }
        for (Request request : failed) {
            if (request.reserved() != null) request.reserved().completeExceptionally(error);
            if (request.result().completeExceptionally(error)) pipelineMetrics.increment(WalPipelineMetrics.Event.FAILED);
        }
    }

    @Override
    public boolean supportsCachedRead() {
        return true;
    }

    @Override
    public boolean ownsExactReadPayloads() {
        // Both read paths call RingBlockCommitCoordinator.copySelectedEntry before unpinning.
        return true;
    }

    @Override
    public void validateCachedRead() throws IOException {
        coordinator.validateCachedRead();
    }

    @Override
    public WalRecord read(WalLocation location) throws IOException {
        return validateRead(location, coordinator.read(location.walOffset()));
    }

    @Override
    public List<WalRecord> readBatch(List<WalLocation> locations) throws IOException {
        List<WalLocation> requested = List.copyOf(locations);
        if (requested.size() == 1) return List.of(read(requested.get(0)));
        var entries = coordinator.readBatch(requested.stream().map(WalLocation::walOffset).toList());
        List<WalRecord> records = new ArrayList<>(requested.size());
        for (int i = 0; i < requested.size(); i++) records.add(validateRead(requested.get(i), entries.get(i)));
        return List.copyOf(records);
    }

    private static WalRecord validateRead(WalLocation location, AlignedWalBlockCodec.Entry entry) throws IOException {
        var record = entry.record();
        if (entry.length() != location.length()
                || record.payload().remaining() != location.payloadLength()
                || record.firstOffset() != location.firstOffset()
                || record.lastOffset() != location.lastOffset()
                || record.leaderEpoch() != location.leaderEpoch())
            throw new WalCorruptionException("WAL location mismatch");
        return record;
    }

    @Override
    public void replay(WalReplayConsumer consumer) throws IOException {
        coordinator.replay(consumer);
    }

    @Override
    public long reclaim(WalReclaimPolicy policy, long desiredBytes) throws IOException {
        return coordinator.reclaim(policy, desiredBytes);
    }

    /**
     * Verify the reclaimable prefix before taking the caller's index lock. Hold
     * that lock from retirement through durable head publication and index update
     * so a reader sees either the existing local batch or the updated index.
     */
    public long reclaimWithIndexUpdate(RemoteCoverageWalReclaimPolicy policy, Object indexLock, LongConsumer updateIndex)
            throws IOException {
        return reclaimWithIndexUpdate(policy, indexLock, null, updateIndex);
    }

    /** Prune matching addresses and finish cache maintenance under the same lock as head publication. */
    public long reclaimWithIndexUpdate(RemoteCoverageWalReclaimPolicy policy, Object indexLock,
                                       PartitionWalIndex index, LongConsumer updateIndex) throws IOException {
        Objects.requireNonNull(indexLock, "indexLock");
        Objects.requireNonNull(updateIndex, "updateIndex");
        return coordinator.reclaim(policy, Long.MAX_VALUE, index != null, (retiredBefore, records, step) -> {
            synchronized (indexLock) {
                long reclaimed = step.commit();
                if (index != null) index.removeReclaimed(retiredBefore, records);
                updateIndex.accept(retiredBefore);
                return reclaimed;
            }
        });
    }

    @Override
    public long reclaimedBeforeOffset() {
        try {
            return checkpoint.current().head();
        } catch (IOException e) {
            return -1;
        }
    }

    @Override
    public long usedBytes() {
        return allocator.usedBytes();
    }

    @Override
    public long capacityBytes() {
        return capacity;
    }

    @Override
    public WalDurabilityStats durabilityStats() {
        return coordinator.durabilityStats();
    }

    public WalPipelineMetrics pipelineMetrics() {
        return pipelineMetrics;
    }

    BlockMetrics blockMetrics() {
        lock.lock();
        try {
            return new BlockMetrics(blocks, groups, bytes, maxGroups);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public WalBlockStats blockStats() {
        var metrics = blockMetrics();
        return new WalBlockStats(metrics.blocks(), metrics.groups(), metrics.bytes(), metrics.maxGroupsPerBlock());
    }

    @Override
    public void close() throws IOException {
        if (Thread.currentThread() == assembler || coordinator.isCallbackContext())
            throw new IOException("Cannot close from a WAL callback");
        boolean owner;
        lock.lock();
        try {
            owner = !closing;
            if (owner) {
                closing = true;
                blockChanged.signal();
            }
        } finally {
            lock.unlock();
        }
        if (!owner) {
            awaitClosed();
            return;
        }
        try {
            boolean interrupted = awaitAssembler();
            IOException error = closeResources();
            if (interrupted) {
                Thread.currentThread().interrupt();
                if (error == null) error = new IOException("Interrupted closing WAL");
            }
            if (error != null) throw error;
            closed.complete(null);
        } catch (Throwable t) {
            closed.completeExceptionally(t);
            throw t;
        }
    }

    private void awaitClosed() throws IOException {
        try {
            closed.join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof IOException io) throw io;
            throw new IOException("WAL close failed", e.getCause());
        }
    }

    private IOException closeResources() {
        IOException error = null;
        try {
            coordinator.close();
        } catch (IOException e) {
            error = e;
        }
        try {
            handle.close();
        } catch (IOException e) {
            if (error == null) error = e;
            else error.addSuppressed(e);
        }
        try {
            ownership.close();
        } catch (IOException e) {
            if (error == null) error = e;
            else error.addSuppressed(e);
        }
        try {
            backend.close();
        } catch (IOException e) {
            if (error == null) error = e;
            else error.addSuppressed(e);
        }
        return error;
    }

    private boolean awaitAssembler() {
        boolean interrupted = false;
        while (assembler.isAlive()) {
            try {
                assembler.join();
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        return interrupted;
    }
}
