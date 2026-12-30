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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** Experimental block-level coordinator for the opt-in SharedWal implementation. */
final class RingBlockCommitCoordinator implements AutoCloseable {
    private static final int MAX_RECLAIM_BLOCKS = 64;
    private static final int MAX_REUSABLE_READ_BYTES = AlignedWalBlockCodec.MAX_REUSABLE_BLOCK_BYTES;

    private static final class ReadBuffer implements AutoCloseable {
        private final AtomicBoolean busy = new AtomicBoolean();
        private ByteBuffer bytes;

        private ByteBuffer prepare(int capacity, int alignment, int length) {
            if (bytes == null) {
                bytes = ByteBuffer.allocateDirect(capacity + alignment - 1).alignedSlice(alignment);
            }
            return bytes.clear().limit(length);
        }

        @Override
        public void close() {
            busy.set(false);
        }
    }

    private static final class Pending {
        final BlockRingAllocator.Address address;
        final long lastId;
        final int groupCount;
        final long recordBytes;
        final AtomicReference<List<List<WalAppendResult>>> locations;
        final CompletableFuture<List<List<WalAppendResult>>> result = new CompletableFuture<>();

        Pending(
                BlockRingAllocator.Address address,
                long lastId,
                int groupCount,
                long recordBytes,
                AtomicReference<List<List<WalAppendResult>>> locations) {
            this.address = address;
            this.lastId = lastId;
            this.groupCount = groupCount;
            this.recordBytes = recordBytes;
            this.locations = locations;
        }
    }

    private static final class Committed {
        private final BlockRingAllocator.Address address;
        private boolean published;

        Committed(BlockRingAllocator.Address address, boolean published) {
            this.address = address;
            this.published = published;
        }

        BlockRingAllocator.Address address() {
            return address;
        }
    }

    private final Object lock = new Object();
    private final BlockRingAllocator allocator;
    private final BlockRingCheckpoint checkpoint;
    private final ParallelRingBlockWriter writer;
    private final WalIoBackend.Handle reader;
    private final long dataStart;
    private final int alignment;
    private final int maxBlock;
    private final long high;
    private final long low;
    private final TreeMap<Long, Pending> pending = new TreeMap<>();
    private final TreeMap<Long, Committed> committed = new TreeMap<>();
    private final ThreadLocal<Boolean> replaying = ThreadLocal.withInitial(() -> false);
    private final ThreadLocal<Boolean> inReclaim = ThreadLocal.withInitial(() -> false);
    private final boolean sharedBarriers;
    private volatile Thread checkpointThread;
    private volatile Thread completionThread;
    private final ExecutorService checkpoints =
            Executors.newSingleThreadExecutor(
                    task -> {
                        Thread thread = new Thread(task, "ring-checkpoints");
                        checkpointThread = thread;
                        return thread;
                    });
    private final ExecutorService completions =
            Executors.newSingleThreadExecutor(
                    task -> {
                        Thread thread = new Thread(task, "ring-completions");
                        completionThread = thread;
                        return thread;
                    });
    private long nextGroup;
    private long committedTail;
    private long durableCohorts;
    private long durableGroups;
    private long durableBytes;
    private long maxGroupsPerCohort;
    private boolean scheduled;
    private boolean rebasing;
    private boolean reclaiming;
    // Remote coverage checks are serialized. Their buffer is never lent to readers or external policies.
    private final ReadBuffer reclaimReadBuffer = new ReadBuffer();
    // At most two concurrent selections per WAL reuse direct memory. Never wait for a slot while pinned.
    private final ReadBuffer[] selectionBuffers = {new ReadBuffer(), new ReadBuffer()};
    private boolean headCheckpointQueued;
    // A negative coverage result is only a hint to defer another disk read.
    // Actual reclamation always rereads and validates the complete block.
    private ReclaimBlocker reclaimBlocker;
    private boolean closing;
    private int activeReads;
    private volatile Throwable failure;

    RingBlockCommitCoordinator(
            BlockRingAllocator allocator,
            BlockRingCheckpoint checkpoint,
            ParallelRingBlockWriter writer,
            WalIoBackend.Handle reader,
            long dataStart,
            BlockRingRecovery.Scan recovered,
            int alignment,
            int maxBlock,
            long high,
            long low)
            throws IOException {
        if (allocator == null
                || checkpoint == null
                || writer == null
                || reader == null
                || recovered == null)
            throw new IllegalArgumentException("Invalid ring coordinator configuration");
        if (dataStart < 0 || alignment < 4096 || (alignment & (alignment - 1)) != 0)
            throw new IllegalArgumentException("Invalid ring coordinator configuration");
        if (maxBlock < alignment
                || maxBlock % alignment != 0
                || maxBlock > AlignedWalBlockCodec.MAX_BLOCK_BYTES
                || !checkpoint.matchesLayout(alignment, high, low))
            throw new IllegalArgumentException("Invalid ring coordinator configuration");
        this.allocator = allocator;
        this.checkpoint = checkpoint;
        this.writer = writer;
        this.reader = reader;
        this.dataStart = dataStart;
        this.alignment = alignment;
        this.maxBlock = maxBlock;
        this.high = high;
        this.low = low;
        var state = checkpoint.current();
        if (allocator.committedTail() != state.tail())
            throw new IOException("Allocator and checkpoint differ");
        if (recovered.lastGroup() != state.lastGroup())
            throw new IOException("Recovered groups and checkpoint differ");
        state = recoverEmpty(allocator, checkpoint, state);
        restoreBlocks(allocator, recovered);
        this.committedTail = state.tail();
        this.nextGroup = Math.addExact(state.lastGroup(), 1);
        this.sharedBarriers = writer.transferBarrierOwnership(checkpoint, this::scheduleBarrier);
        checkpoint.observeForces(writer.pipelineMetrics);
    }

    private static BlockRingCheckpoint.State recoverEmpty(BlockRingAllocator allocator,
            BlockRingCheckpoint checkpoint, BlockRingCheckpoint.State state) throws IOException {
        if (state.head() != state.tail()) return state;
        long target = allocator.emptyRebaseTarget();
        if (target == state.tail()) return state;
        checkpoint.rebaseEmpty(target);
        allocator.emptyRebaseCheckpointForced(target);
        return checkpoint.current();
    }

    private void restoreBlocks(BlockRingAllocator allocator, BlockRingRecovery.Scan recovered)
            throws IOException {
        var addresses = allocator.committedAddresses();
        if (addresses.size() != recovered.blocks().size())
            throw new IOException("Recovered block count differs");
        for (int i = 0; i < addresses.size(); i++) {
            var address = addresses.get(i);
            var block = recovered.blocks().get(i);
            if (address.reservedStart() != block.reservedStart()
                    || address.blockStart() != block.blockStart()
                    || address.end() != block.end())
                throw new IOException("Recovered block addresses differ");
            committed.put(address.blockStart(), new Committed(address, true));
        }
    }

    /** The unreserved entry point must own, validate and size every group itself. */
    CompletableFuture<List<List<WalAppendResult>>> appendGroups(List<List<WalRecord>> input) {
        if (input == null || input.isEmpty()) throw new IllegalArgumentException("Empty block");
        List<List<WalRecord>> groups = new ArrayList<>(input.size());
        long bytes = AlignedWalBlockCodec.HEADER_BYTES;
        for (List<WalRecord> group : input) {
            var records = List.copyOf(group);
            if (records.isEmpty()) throw new IllegalArgumentException("Empty group");
            bytes = Math.addExact(bytes, WalRecordCodec.HEADER_BYTES);
            for (WalRecord record : records) {
                if (record.type() == WalRecordType.GROUP_COMMIT)
                    throw new IllegalArgumentException("Internal record");
                bytes = Math.addExact(bytes, WalRecordCodec.encodedLength(record));
            }
            groups.add(records);
        }
        return submitPrepared(groups, bytes, null);
    }

    ParallelRingBlockWriter.OpenSubmission reserveOpen(int length) throws IOException {
        synchronized (lock) {
            awaitRebaseLocked();
            return writer.reserveOpen(length);
        }
    }

    // The ring is empty. Returning a capacity error here can send an earlier
    // batch back to the producer for retry while a later batch is admitted.
    // Only the checkpoint worker can finish the rebase; it needs no admission lock.
    private void awaitRebaseLocked() throws IOException {
        while (rebasing && !closing && failure == null) {
            try {
                lock.wait();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ParallelRingBlockWriter.BusyException("Interrupted waiting for empty ring rebase");
            }
        }
        checkOpen();
    }

    /** Fast failure check for a group fitting in already-reserved space. */
    void checkAdmission() throws IOException {
        Throwable cause = failure;
        if (cause != null || allocator.fenced()) throw new IOException("Ring coordinator fenced", cause);
    }

    void growOpen(ParallelRingBlockWriter.OpenSubmission open, int length) throws IOException {
        synchronized (lock) {
            checkHealthy();
            writer.growOpen(open, length);
        }
    }

    void sealOpen(ParallelRingBlockWriter.OpenSubmission open) throws IOException {
        synchronized (lock) {
            checkHealthy();
            writer.sealOpen(open);
        }
    }

    CompletableFuture<List<List<WalAppendResult>>> submitOpen(CoordinatedRingWalAdapter.SealedBlock block) {
        return submitPrepared(block.groups, block.encodedBytes, block.reservation);
    }

    private CompletableFuture<List<List<WalAppendResult>>> submitPrepared(
        List<List<WalRecord>> groups, long encodedBytes, ParallelRingBlockWriter.OpenSubmission open
    ) {
        if (groups.isEmpty()) throw new IllegalArgumentException("Empty block");
        if (encodedBytes > maxBlock) throw new IllegalArgumentException("Block too large");
        long markerBytes = (long) groups.size() * WalRecordCodec.HEADER_BYTES;
        long recordBytes = encodedBytes - AlignedWalBlockCodec.HEADER_BYTES - markerBytes;
        if (recordBytes < (long) groups.size() * WalRecordCodec.MIN_RECORD_BYTES)
            throw new IllegalArgumentException("Block cannot contain the admitted groups");
        int length = Math.toIntExact(((encodedBytes + alignment - 1) / alignment) * alignment);
        if (length > maxBlock) throw new IllegalArgumentException("Block too large");
        synchronized (lock) {
            try {
                awaitRebaseLocked();
            } catch (IOException e) {
                return CompletableFuture.failedFuture(e);
            }
            // Reserve IDs in submission order. Both paths own the validated group lists.
            long firstGroup = nextGroup;
            long after = Math.addExact(firstGroup, groups.size());
            AtomicReference<List<List<WalAppendResult>>> locations =
                    new AtomicReference<>();
            final ParallelRingBlockWriter.Submission submission;
            try {
                java.util.function.LongFunction<ByteBuffer> encoder = offset -> {
                    List<AlignedWalBlockCodec.Group> encoded = new ArrayList<>(groups.size());
                    long id = firstGroup;
                    for (var records : groups) encoded.add(new AlignedWalBlockCodec.Group(id++, records));
                    var block = writer.preferredWriteAlignment() == alignment
                            ? AlignedWalBlockCodec.encodeForWrite(offset, high, low, alignment, encoded)
                            : AlignedWalBlockCodec.encodeWithLocations(offset, high, low, alignment, encoded);
                    block.verifyEncodedBytes(encodedBytes);
                    locations.set(block.groups());
                    return block.bytes();
                };
                submission = open == null ? writer.submitOwned(length, encoder) : writer.submitReserved(open, length, encoder);
            } catch (IOException e) {
                return CompletableFuture.failedFuture(e);
            }
            Pending item = new Pending(submission.address(), after - 1, groups.size(), recordBytes, locations);
            pending.put(item.address.reservedStart(), item);
            nextGroup = after;
            submission.forced().whenComplete((address, error) -> onForced(error));
            return item.result.copy();
        }
    }

    private void onForced(Throwable error) {
        synchronized (lock) {
            if (failure != null) return;
            if (error != null) {
                fenceLocked(error);
                return;
            }
            if (!scheduled) {
                scheduled = true;
                checkpoints.execute(this::commitLoop);
            }
        }
    }

    private void scheduleBarrier() {
        synchronized (lock) {
            if (failure != null) {
                writer.failUnforced(failure);
            } else if (!scheduled) {
                scheduled = true;
                checkpoints.execute(this::commitLoop);
            }
        }
    }

    private void commitLoop() {
        try {
            while (true) {
                List<Pending> cohort = new ArrayList<>();
                long tail;
                synchronized (lock) {
                    if (failure != null) return;
                    if (sharedBarriers && headCheckpointQueued) {
                        // The head task is already in this executor. Yield before taking more data
                        // so continuous writes cannot postpone a ready reclamation checkpoint.
                        checkpoints.execute(this::commitLoop);
                        return;
                    }
                    long forcedTail = allocator.contiguousForcedTail();
                    tail = committedTail;
                    for (Pending item : pending.values()) {
                        if (item.address.reservedStart() != tail || item.address.end() > forcedTail) break;
                        tail = item.address.end();
                        cohort.add(item);
                    }
                    if (cohort.isEmpty() && (!sharedBarriers || !writer.hasWrittenBlocks())) {
                        scheduled = false;
                        return;
                    }
                }
                if (cohort.isEmpty()) {
                    writer.forceWrittenOrCheckpoint(false);
                    continue;
                }
                checkpointTail(tail, cohort.get(cohort.size() - 1).lastId);
                if (!publishCheckpointedCohort(cohort, tail)) return;
            }
        } catch (Throwable t) {
            synchronized (lock) {
                fenceLocked(t);
            }
        }
    }

    private void checkpointTail(long tail, long lastGroup) throws IOException {
        if (sharedBarriers) {
            checkpoint.advanceTail(tail, lastGroup, () -> writer.forceWrittenOrCheckpoint(true));
        } else {
            checkpoint.advanceTail(tail, lastGroup);
        }
    }

    private boolean publishCheckpointedCohort(List<Pending> cohort, long tail) throws IOException {
        long checkpointNanos = System.nanoTime();
        synchronized (lock) {
            if (failure != null) return false;
            allocator.tailCheckpointForced(tail);
            committedTail = tail;
            long cohortGroups = 0;
            for (Pending item : cohort) {
                pending.remove(item.address.reservedStart());
                committed.put(item.address.blockStart(), new Committed(item.address, false));
                cohortGroups += item.groupCount;
                durableBytes += item.recordBytes;
            }
            durableCohorts++;
            durableGroups += cohortGroups;
            maxGroupsPerCohort = Math.max(maxGroupsPerCohort, cohortGroups);
            completions.execute(() -> complete(cohort, checkpointNanos));
            return true;
        }
    }

    /** Read and revalidate the whole committed block while its physical range is pinned. */
    AlignedWalBlockCodec.Entry read(long offset) throws IOException {
        final Committed block;
        final BlockRingAllocator.Pin pin;
        synchronized (lock) {
            if (closing || failure != null)
                throw new IOException("Ring coordinator fenced or closed", failure);
            var candidate = committed.floorEntry(offset);
            if (candidate == null || offset >= candidate.getValue().address().end())
                throw new IOException("Unknown WAL location");
            block = candidate.getValue();
            pin = allocator.pin(block.address());
            activeReads++;
        }
        try (pin; ReadBuffer buffer = borrowReadBuffer(block.address())) {
            var decoded = readBorrowedBlock(block.address(), buffer);
            for (var group : decoded.groups())
                for (var entry : group.records()) {
                    if (entry.walOffset() == offset) return copySelectedEntry(entry);
                }
            throw new IOException("Unknown WAL record");
        } finally {
            synchronized (lock) {
                activeReads--;
                lock.notifyAll();
            }
        }
    }

    /** Read each requested block once, preserving caller order and validating every requested address. */
    List<AlignedWalBlockCodec.Entry> readBatch(List<Long> offsets) throws IOException {
        Objects.requireNonNull(offsets, "offsets");
        if (offsets.isEmpty()) return List.of();
        // Snapshot once outside the coordinator lock. Kafka ordering alone says nothing about WAL addresses.
        long[] requested = new long[offsets.size()];
        boolean ordered = true;
        for (int i = 0; i < requested.length; i++) {
            requested[i] = Objects.requireNonNull(offsets.get(i), "offset");
            if (i > 0 && requested[i] <= requested[i - 1]) ordered = false;
        }
        var results = new AlignedWalBlockCodec.Entry[requested.length];
        if (ordered) readOrdered(requested, results);
        else readUnordered(requested, results);
        return List.copyOf(Arrays.asList(results));
    }

    private Committed blockForOffset(long offset) throws IOException {
        var candidate = committed.floorEntry(offset);
        if (candidate == null || offset >= candidate.getValue().address().end())
            throw new IOException("Unknown WAL location");
        return candidate.getValue();
    }

    private void readOrdered(long[] offsets, AlignedWalBlockCodec.Entry[] results) throws IOException {
        Committed[] blocks = new Committed[offsets.length];
        int[] ends = new int[offsets.length];
        int count = 0;
        synchronized (lock) {
            checkOpen();
            int next = 0;
            while (next < offsets.length) {
                Committed block = blockForOffset(offsets[next]);
                blocks[count] = block;
                long end = block.address().end();
                do {
                    next++;
                } while (next < offsets.length && offsets[next] < end);
                ends[count++] = next;
            }
        }
        for (int i = 0; i < count; i++) {
            int from = i == 0 ? 0 : ends[i - 1];
            int to = ends[i];
            readSelectedBlock(blocks[i], decoded -> {
                int cursor = from;
                for (var group : decoded.groups()) {
                    for (var entry : group.records()) {
                        if (entry.walOffset() != offsets[cursor]) continue;
                        results[cursor++] = copySelectedEntry(entry);
                        if (cursor == to) return;
                    }
                }
                throw new IOException("Unknown WAL record");
            });
        }
    }

    private void readUnordered(long[] offsets, AlignedWalBlockCodec.Entry[] results) throws IOException {
        Map<Committed, Map<Long, List<Integer>>> blocks = new LinkedHashMap<>();
        synchronized (lock) {
            checkOpen();
            for (int i = 0; i < offsets.length; i++) {
                long offset = offsets[i];
                blocks.computeIfAbsent(blockForOffset(offset), ignored -> new HashMap<>())
                    .computeIfAbsent(offset, ignored -> new ArrayList<>()).add(i);
            }
        }
        for (var block : blocks.entrySet()) {
            readSelectedBlock(block.getKey(), decoded -> {
                int matched = 0;
                for (var group : decoded.groups()) {
                    for (var entry : group.records()) {
                        List<Integer> indexes = block.getValue().get(entry.walOffset());
                        if (indexes != null) {
                            var owned = copySelectedEntry(entry);
                            for (int index : indexes) results[index] = owned;
                            matched++;
                        }
                    }
                }
                if (matched != block.getValue().size()) throw new IOException("Unknown WAL record");
            });
        }
    }

    @FunctionalInterface
    private interface BlockSelection {
        void select(AlignedWalBlockCodec.DecodedBlock decoded) throws IOException;
    }

    private void readSelectedBlock(Committed selected, BlockSelection selection) throws IOException {
        BlockRingAllocator.Pin pin;
        synchronized (lock) {
            checkOpen();
            if (committed.get(selected.address().blockStart()) != selected)
                throw new IOException("WAL block was reclaimed during batch read");
            pin = allocator.pin(selected.address());
            activeReads++;
        }
        try (pin; ReadBuffer buffer = borrowReadBuffer(selected.address())) {
            // Decode and validate the entire block before matching. No borrowed DATA may outlive the pin.
            selection.select(readBorrowedBlock(selected.address(), buffer));
        } finally {
            synchronized (lock) {
                activeReads--;
                lock.notifyAll();
            }
        }
    }

    private AlignedWalBlockCodec.DecodedBlock readBlock(BlockRingAllocator.Address address)
            throws IOException {
        return AlignedWalBlockCodec.decode(readBlockBytes(address, null), address.blockStart(), high, low, alignment);
    }

    private boolean canReuseReadBuffer(BlockRingAllocator.Address address) {
        return alignment == 4096 && reader.preferredReadAlignment() == alignment &&
            address.end() - address.blockStart() <= Math.min(maxBlock, MAX_REUSABLE_READ_BYTES);
    }

    private ReadBuffer borrowReadBuffer(BlockRingAllocator.Address address) {
        if (canReuseReadBuffer(address)) {
            for (ReadBuffer buffer : selectionBuffers) {
                if (buffer.busy.compareAndSet(false, true)) return buffer;
            }
        }
        return null;
    }

    // Only copySelectedEntry may carry DATA out of the buffer's try-with-resources scope.
    private AlignedWalBlockCodec.DecodedBlock readBorrowedBlock(BlockRingAllocator.Address address, ReadBuffer buffer)
            throws IOException {
        return AlignedWalBlockCodec.decodeForReadSelection(
            readBlockBytes(address, buffer), address.blockStart(), high, low, alignment);
    }

    private static AlignedWalBlockCodec.Entry copySelectedEntry(AlignedWalBlockCodec.Entry entry) {
        WalRecord record = entry.record();
        if (record.type() != WalRecordType.DATA) return entry;
        WalRecord owned = WalRecord.data(record.topicIdHigh(), record.topicIdLow(), record.partition(),
            record.leaderEpoch(), record.firstOffset(), record.lastOffset(), record.payload());
        return new AlignedWalBlockCodec.Entry(owned, entry.walOffset(), entry.length());
    }

    private ByteBuffer readBlockBytes(BlockRingAllocator.Address address, ReadBuffer buffer) throws IOException {
        int length = Math.toIntExact(address.end() - address.blockStart());
        ByteBuffer data = buffer == null ? ByteBuffer.allocate(length) :
            buffer.prepare(Math.min(maxBlock, MAX_REUSABLE_READ_BYTES), alignment, length);
        long offset = Math.addExact(dataStart, address.physical());
        while (data.hasRemaining()) {
            int read = reader.read(data, offset + data.position());
            if (read <= 0) throw new IOException("Short ring read");
        }
        return data.flip();
    }

    void replay(WalReplayConsumer consumer) throws IOException {
        Objects.requireNonNull(consumer, "consumer");
        List<Committed> snapshot;
        List<BlockRingAllocator.Pin> pins = new ArrayList<>();
        synchronized (lock) {
            checkOpen();
            snapshot = List.copyOf(committed.values());
            try {
                for (Committed block : snapshot) pins.add(allocator.pin(block.address()));
            } catch (IOException e) {
                for (var pin : pins) pin.close();
                throw e;
            }
            activeReads++;
        }
        boolean previous = replaying.get();
        replaying.set(true);
        try {
            for (Committed block : snapshot) {
                for (var group : readBlock(block.address()).groups())
                    for (var entry : group.records())
                        consumer.accept(
                                entry.record(),
                                new WalAppendResult(entry.walOffset(), entry.length()));
            }
        } finally {
            replaying.set(previous);
            for (var pin : pins) pin.close();
            synchronized (lock) {
                activeReads--;
                lock.notifyAll();
            }
        }
    }

    /**
     * Reclaim complete oldest blocks only after policy approval, reader drainage and head force.
     */
    long reclaim(WalReclaimPolicy policy, long desiredBytes) throws IOException {
        return reclaim(policy, desiredBytes, false, (head, records, step) -> step.commit());
    }

    @FunctionalInterface
    interface ReclaimStep {
        long commit() throws IOException;
    }

    @FunctionalInterface
    interface ReclaimCommitter {
        long commit(long retiredBefore, PartitionWalIndex.ReclaimedRecords records, ReclaimStep step) throws IOException;
    }

    long reclaim(WalReclaimPolicy policy, long desiredBytes, boolean collectRecords,
                 ReclaimCommitter committer) throws IOException {
        Objects.requireNonNull(policy, "policy");
        if (desiredBytes <= 0) throw new IllegalArgumentException("Invalid desired bytes");
        if (replaying.get()) throw new IOException("Cannot reclaim from replay callback");
        synchronized (lock) {
            checkOpen();
            if (reclaiming) return 0;
            reclaiming = true;
        }
        inReclaim.set(true);
        try {
            long released = 0;
            while (released < desiredBytes) {
                long count = reclaimBatch(policy, desiredBytes - released, collectRecords, committer);
                if (count == 0) break;
                released = Math.addExact(released, count);
            }
            return released;
        } finally {
            inReclaim.remove();
            synchronized (lock) {
                reclaiming = false;
                lock.notifyAll();
            }
        }
    }

    private record ReclaimSnapshot(List<Committed> blocks, List<BlockRingAllocator.Pin> pins) { }
    private record ApprovedPrefix(List<Committed> blocks, long lastId) { }
    private record ReclaimBlocker(Committed block, RemoteCoverageWalReclaimPolicy.DataIdentity identity) { }

    private ReclaimSnapshot pinReclaimCandidates(long desiredBytes) throws IOException {
        List<Committed> candidates = new ArrayList<>();
        List<BlockRingAllocator.Pin> pins = new ArrayList<>();
        synchronized (lock) {
            checkHealthy();
            long selectedBytes = 0;
            try {
                for (Committed block : committed.values()) {
                    if (!block.published || candidates.size() == MAX_RECLAIM_BLOCKS || selectedBytes >= desiredBytes)
                        break;
                    pins.add(allocator.pin(block.address()));
                    candidates.add(block);
                    selectedBytes = Math.addExact(selectedBytes,
                        block.address().end() - block.address().reservedStart());
                }
            } catch (IOException | RuntimeException failure) {
                for (var pin : pins) pin.close();
                throw failure;
            }
        }
        return new ReclaimSnapshot(candidates, pins);
    }

    private ApprovedPrefix approveReclaimPrefix(List<Committed> candidates, WalReclaimPolicy policy,
                                                PartitionWalIndex.ReclaimedRecords records) throws IOException {
        List<Committed> approved = new ArrayList<>();
        long lastId = -1;
        for (Committed block : candidates) {
            if (policy instanceof RemoteCoverageWalReclaimPolicy remote && reclaimBlocker != null &&
                reclaimBlocker.block() == block && !remote.matches(reclaimBlocker.identity())) break;
            boolean remoteCoverage = policy instanceof RemoteCoverageWalReclaimPolicy;
            ByteBuffer blockBytes = readBlockBytes(block.address(),
                remoteCoverage && canReuseReadBuffer(block.address()) ? reclaimReadBuffer : null);
            var decoded = remoteCoverage
                ? AlignedWalBlockCodec.decodeForRemoteReclaim(blockBytes, block.address().blockStart(), high, low, alignment)
                : AlignedWalBlockCodec.decode(blockBytes, block.address().blockStart(), high, low, alignment);
            boolean covered = true;
            for (var group : decoded.groups()) {
                for (var entry : group.records()) {
                    if (!recordReclaimable(block, blockBytes, entry, policy)) {
                        covered = false;
                        break;
                    }
                }
                if (!covered) break;
            }
            if (!covered) break;
            if (records != null) records.collectReclaimed(decoded);
            if (reclaimBlocker != null && reclaimBlocker.block() == block) reclaimBlocker = null;
            approved.add(block);
            lastId = decoded.groups().get(decoded.groups().size() - 1).id();
        }
        return new ApprovedPrefix(approved, lastId);
    }

    private boolean recordReclaimable(Committed block, ByteBuffer blockBytes, AlignedWalBlockCodec.Entry entry,
                                      WalReclaimPolicy policy) {
        WalRecord record = entry.record();
        if (policy instanceof RemoteCoverageWalReclaimPolicy remote && record.type() == WalRecordType.DATA) {
            int start = Math.toIntExact(entry.walOffset() - block.address().blockStart()) + WalRecordCodec.HEADER_BYTES;
            ByteBuffer payload = blockBytes.slice(start, entry.length() - WalRecordCodec.HEADER_BYTES);
            if (remote.matchesRecord(record, payload)) return true;
            reclaimBlocker = new ReclaimBlocker(block, RemoteCoverageWalReclaimPolicy.identity(record, payload));
            return false;
        }
        boolean accepted = policy.canReclaim(record, new WalAppendResult(entry.walOffset(), entry.length()));
        if (!accepted) reclaimBlocker = null;
        return accepted;
    }

    private List<BlockRingAllocator.Retirement> prepareRetirements(List<Committed> approved) throws IOException {
        synchronized (lock) {
            checkHealthy();
            var iterator = committed.values().iterator();
            for (Committed block : approved) {
                if (!iterator.hasNext() || iterator.next() != block)
                    throw new IOException("Reclaim prefix changed");
            }
            return allocator.prepareRetirements(approved.stream().map(Committed::address).toList());
        }
    }

    private long reclaimBatch(WalReclaimPolicy policy, long desiredBytes, boolean collectRecords,
                              ReclaimCommitter committer) throws IOException {
        var records = collectRecords ? new PartitionWalIndex.ReclaimedRecords() : null;
        ReclaimSnapshot snapshot = pinReclaimCandidates(desiredBytes);
        ApprovedPrefix approved;
        try {
            approved = approveReclaimPrefix(snapshot.blocks(), policy, records);
        } finally {
            for (var pin : snapshot.pins()) pin.close();
        }
        if (approved.blocks().isEmpty()) return 0;
        // This reclaim owns the physical prefix. A new reader can still pin it
        // until retirement begins and is covered by the usual drain below.
        long retiredBefore = approved.blocks().get(approved.blocks().size() - 1).address().end();
        return committer.commit(retiredBefore, records, () -> commitReclaim(approved));
    }

    private long commitReclaim(ApprovedPrefix approved) throws IOException {
        var retirements = prepareRetirements(approved.blocks());
        for (var retirement : retirements) awaitReaders(retirement);
        var done = new CompletableFuture<Long>();
        synchronized (lock) {
            checkHealthy();
            checkpoints.execute(() -> finishRetirements(approved.blocks(), retirements, approved.lastId(), done));
            headCheckpointQueued = true;
        }
        try {
            return done.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            synchronized (lock) {
                fenceLocked(e);
            }
            throw new IOException("Interrupted waiting for ring head checkpoint", e);
        } catch (ExecutionException e) {
            throw new IOException("Ring head checkpoint failed", e.getCause());
        }
    }

    private void finishRetirements(List<Committed> blocks, List<BlockRingAllocator.Retirement> retirements,
                                   long lastId, CompletableFuture<Long> done) {
        synchronized (lock) {
            headCheckpointQueued = false;
        }
        try {
            checkpoint.advanceHead(retirements.get(retirements.size() - 1).newHead(), lastId);
            long rebase = -1;
            long released = 0;
            synchronized (lock) {
                checkHealthy();
                for (int i = 0; i < blocks.size(); i++) {
                    allocator.headCheckpointsForced(retirements.get(i));
                    Committed block = blocks.get(i);
                    committed.remove(block.address().blockStart());
                    released = Math.addExact(released, block.address().end() - block.address().reservedStart());
                }
                if (committed.isEmpty() && pending.isEmpty() && allocator.empty()) {
                    long target = allocator.emptyRebaseTarget();
                    if (target != committedTail) {
                        rebasing = true;
                        rebase = target;
                    }
                }
            }
            if (rebase >= 0) {
                checkpoint.rebaseEmpty(rebase);
                synchronized (lock) {
                    checkHealthy();
                    allocator.emptyRebaseCheckpointForced(rebase);
                    committedTail = rebase;
                    rebasing = false;
                    lock.notifyAll();
                }
            }
            done.complete(released);
        } catch (Throwable t) {
            synchronized (lock) {
                fenceLocked(t);
            }
            done.completeExceptionally(t);
        }
    }

    private void awaitReaders(BlockRingAllocator.Retirement retirement) throws IOException {
        try {
            retirement.readersDrained().get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            synchronized (lock) {
                fenceLocked(e);
            }
            throw new IOException("Interrupted waiting for ring readers", e);
        } catch (ExecutionException e) {
            synchronized (lock) {
                fenceLocked(e);
            }
            throw new IOException("Reader drainage failed", e);
        }
    }

    private void checkHealthy() throws IOException {
        if (failure != null) throw new IOException("Ring coordinator fenced", failure);
    }

    private void checkOpen() throws IOException {
        if (closing || failure != null)
            throw new IOException("Ring coordinator fenced or closed", failure);
    }

    void validateCachedRead() throws IOException {
        synchronized (lock) {
            checkOpen();
        }
    }

    WalDurabilityStats durabilityStats() {
        synchronized (lock) {
            return writer.pipelineMetrics.durabilityStats(durableCohorts, durableGroups, durableBytes, maxGroupsPerCohort);
        }
    }

    boolean isCallbackContext() {
        return replaying.get() || inReclaim.get()
                || Thread.currentThread() == checkpointThread
                || Thread.currentThread() == completionThread;
    }

    private void complete(List<Pending> cohort, long checkpointNanos) {
        try {
            for (Pending item : cohort) {
                writer.pipelineMetrics.record(WalPipelineMetrics.Stage.TAIL_TO_CALLBACK, System.nanoTime() - checkpointNanos);
                item.result.complete(item.locations.get());
                synchronized (lock) {
                    Committed block = committed.get(item.address.blockStart());
                    if (block != null) block.published = true;
                }
            }
        } catch (Throwable t) {
            for (Pending item : cohort) item.result.completeExceptionally(t);
            synchronized (lock) {
                fenceLocked(t);
            }
        }
    }

    private void fenceLocked(Throwable error) {
        if (failure != null) return;
        failure = error;
        lock.notifyAll();
        allocator.fence();
        if (sharedBarriers) writer.failUnforced(error);
        List<Pending> failed = new ArrayList<>(pending.values());
        pending.clear();
        completions.execute(() -> failed.forEach(item -> item.result.completeExceptionally(error)));
    }

    @Override
    public void close() throws IOException {
        if (isCallbackContext()) throw new IOException("Cannot close coordinator from callback");
        boolean interrupted = false;
        synchronized (lock) {
            closing = true;
            lock.notifyAll();
            while (activeReads != 0 || reclaiming) {
                try {
                    lock.wait();
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            for (ReadBuffer buffer : selectionBuffers) buffer.bytes = null;
            reclaimReadBuffer.bytes = null;
        }
        IOException error = null;
        try {
            writer.close();
        } catch (IOException e) {
            error = e;
        }
        checkpoints.shutdown();
        try {
            await(checkpoints);
        } catch (IOException e) {
            error = merge(error, e);
        }
        completions.shutdown();
        try {
            await(completions);
        } catch (IOException e) {
            error = merge(error, e);
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
            error = merge(error, new IOException("Interrupted while closing ring coordinator"));
        }
        if (error != null) throw error;
    }

    private static IOException merge(IOException first, IOException next) {
        if (first == null) return next;
        first.addSuppressed(next);
        return first;
    }

    private static void await(ExecutorService executor) throws IOException {
        boolean interrupted = false;
        while (!executor.isTerminated()) {
            try {
                executor.awaitTermination(1, TimeUnit.DAYS);
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while closing ring coordinator");
        }
    }
}
