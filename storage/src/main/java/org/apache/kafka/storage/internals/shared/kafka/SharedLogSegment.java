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
package org.apache.kafka.storage.internals.shared.kafka;

import org.apache.kafka.common.network.TransferableChannel;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.AbstractRecords;
import org.apache.kafka.common.record.internal.FileRecords;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.Records;
import org.apache.kafka.common.utils.AbstractIterator;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.storage.internals.epoch.LeaderEpochFileCache;
import org.apache.kafka.storage.internals.log.AppendOrigin;
import org.apache.kafka.storage.internals.log.CompletedTxn;
import org.apache.kafka.storage.internals.log.FetchDataInfo;
import org.apache.kafka.storage.internals.log.LazyIndex;
import org.apache.kafka.storage.internals.log.LogConfig;
import org.apache.kafka.storage.internals.log.LogFileUtils;
import org.apache.kafka.storage.internals.log.LogOffsetMetadata;
import org.apache.kafka.storage.internals.log.LogSegment;
import org.apache.kafka.storage.internals.log.LogSegmentOffsetOverflowException;
import org.apache.kafka.storage.internals.log.OffsetIndex;
import org.apache.kafka.storage.internals.log.OffsetPosition;
import org.apache.kafka.storage.internals.log.ProducerAppendInfo;
import org.apache.kafka.storage.internals.log.ProducerStateManager;
import org.apache.kafka.storage.internals.log.RollParams;
import org.apache.kafka.storage.internals.log.TimeIndex;
import org.apache.kafka.storage.internals.log.TimestampOffset;
import org.apache.kafka.storage.internals.log.TransactionIndex;
import org.apache.kafka.storage.internals.shared.SharedStorageEngine;
import org.apache.kafka.storage.internals.shared.metadata.SharedPartitionId;
import org.apache.kafka.storage.internals.shared.wal.WalAppendContext;
import org.apache.kafka.storage.internals.shared.wal.WalCapacityExceededException;
import org.apache.kafka.storage.internals.shared.wal.WalLocation;
import org.apache.kafka.storage.internals.shared.wal.WalPipelineMetrics;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutionException;
import java.util.stream.Stream;
import java.util.zip.CRC32C;

/**
 * Kafka 4.3.x compatibility segment backed by SharedStorageEngine rather than a per-partition .log payload file.
 *
 * <p>The inherited FileRecords is intentionally a zero-byte placeholder. Kafka offset/time/transaction index files
 * remain available as lightweight compatibility metadata, while Kafka RecordBatch payload bytes live in the
 * broker-wide replicated WAL and, once remotely committed, shared object storage.</p>
 *
 * <p>Reads and unclean-restart recovery are tier-agnostic: the engine prefers a surviving local WAL batch and falls
 * back to the checksummed immutable remote batch after that WAL prefix has been safely reclaimed.</p>
 */
public final class SharedLogSegment extends LogSegment {
    private final SharedStorageEngine storage;
    private final SharedPartitionId partition;
    private final int indexIntervalBytes;
    private final Time time;
    private final ConcurrentNavigableMap<Long, BatchMetadata> batches = new ConcurrentSkipListMap<>();

    private volatile int logicalSize;
    private volatile int bytesSinceLastIndexEntry;
    private volatile long lastOffset;
    private volatile long firstBatchTimestamp = RecordBatch.NO_TIMESTAMP;
    private volatile TimestampOffset maxTimestampAndOffset = TimestampOffset.UNKNOWN;
    private volatile long createdMs;
    private volatile long lastModifiedMs;
    private volatile int latestLeaderEpoch = RecordBatch.NO_PARTITION_LEADER_EPOCH;

    private SharedLogSegment(
        FileRecords placeholder,
        LazyIndex<OffsetIndex> offsetIndex,
        LazyIndex<TimeIndex> timeIndex,
        TransactionIndex txnIndex,
        long baseOffset,
        LogConfig config,
        Time time,
        SharedStorageEngine storage,
        SharedPartitionId partition
    ) {
        super(
            placeholder,
            offsetIndex,
            timeIndex,
            txnIndex,
            baseOffset,
            config.indexInterval,
            config.randomSegmentJitter(),
            time
        );
        this.storage = storage;
        this.partition = partition;
        this.indexIntervalBytes = config.indexInterval;
        this.time = time;
        this.lastOffset = baseOffset - 1;
        this.createdMs = time.milliseconds();
        this.lastModifiedMs = createdMs;
    }

    public static SharedLogSegment open(
        File dir,
        long baseOffset,
        LogConfig config,
        Time time,
        SharedStorageEngine storage,
        SharedPartitionId partition,
        boolean fileAlreadyExists,
        String fileSuffix
    ) throws IOException {
        Files.createDirectories(dir.toPath());
        int maxIndexSize = config.maxIndexSize;
        FileRecords placeholder = FileRecords.open(
            LogFileUtils.logFile(dir, baseOffset, fileSuffix),
            fileAlreadyExists,
            0,
            false
        );
        if (placeholder.sizeInBytes() != 0) {
            placeholder.close();
            throw new IOException("Shared logical segment payload placeholder is not empty: " +
                LogFileUtils.logFile(dir, baseOffset, fileSuffix));
        }
        SharedLogSegment segment = new SharedLogSegment(
            placeholder,
            LazyIndex.forOffset(LogFileUtils.offsetIndexFile(dir, baseOffset, fileSuffix), baseOffset, maxIndexSize),
            LazyIndex.forTime(LogFileUtils.timeIndexFile(dir, baseOffset, fileSuffix), baseOffset, maxIndexSize),
            new TransactionIndex(baseOffset, LogFileUtils.transactionIndexFile(dir, baseOffset, fileSuffix)),
            baseOffset,
            config,
            time,
            storage,
            partition
        );
        if (fileAlreadyExists) {
            segment.restoreLogicalMetadata(dir);
        }
        return segment;
    }

    @Override
    public void append(long largestOffset, MemoryRecords records) throws IOException {
        SharedAppendScope scope = SharedAppendScope.current();
        if (scope != null) {
            scope.claimPartition(partition);
            // SharedUnifiedLog obtains its own confirmation after publishing Kafka state.
            appendAndReserve(largestOffset, records, scope.tracker(), scope.generation(), scope);
            return;
        }
        if (records.sizeInBytes() == 0) {
            return;
        }

        List<KafkaRecordBatchAdapter.SerializedBatch> serialized = KafkaRecordBatchAdapter.serializeBatches(records);
        if (serialized.isEmpty()) {
            return;
        }

        // Both leader and follower calls must reject a wrong Kafka tail before
        // their record batches become durable in the broker-wide WAL. A late
        // check leaves a phantom, potentially replayable WAL group on failure.
        validateLargestOffsetBeforeWal(largestOffset, serialized);
        appendToWal(batchesRequiringWal(serialized));
        materializeLogicalMetadata(serialized);
    }

    /**
     * Experimental entry point for a caller that separately fences the log end,
     * high watermark, reads and acknowledgements at the returned confirmation.
     * The ordinary append path remains synchronous until those Kafka boundaries
     * are wired and verified. The caller serializes appends to this segment.
     */
    CompletableFuture<Void> appendTracked(
        long largestOffset,
        MemoryRecords records,
        PartitionDurableOffsetTracker tracker,
        long generation
    ) throws IOException {
        var reservation = appendAndReserve(largestOffset, records, tracker, generation, SharedAppendScope.current());
        // Only a caller observing the result needs a cancellation-isolated future.
        return reservation == null ? CompletableFuture.completedFuture(null) : reservation.confirmed();
    }

    /** Returns the bound reservation, or null for an empty append. */
    private PartitionDurableOffsetTracker.Reservation appendAndReserve(
        long largestOffset,
        MemoryRecords records,
        PartitionDurableOffsetTracker tracker,
        long generation,
        SharedAppendScope scope
    ) throws IOException {
        Objects.requireNonNull(records, "records");
        Objects.requireNonNull(tracker, "tracker");
        if (records.sizeInBytes() == 0) {
            return null;
        }
        List<KafkaRecordBatchAdapter.SerializedBatch> serialized = KafkaRecordBatchAdapter.serializeBatches(records);
        if (serialized.isEmpty()) {
            return null;
        }
        validateLargestOffsetBeforeWal(largestOffset, serialized);
        List<SharedStorageEngine.OwnedDataBatch> group = batchesRequiringWal(serialized);
        long firstOffset = serialized.get(0).firstOffset();
        long endOffset = Math.addExact(largestOffset, 1L);
        PartitionDurableOffsetTracker.Reservation reservation =
            tracker.reserve(generation, firstOffset, endOffset, records.sizeInBytes());
        storage.recordTrackedAppend();
        CompletableFuture<Void> materializedAndDurable = new CompletableFuture<>();
        CompletableFuture<Void> published = scope == null ? CompletableFuture.completedFuture(null) : scope.published();
        reservation.bind(materializedAndDurable, published);
        CompletableFuture<List<WalLocation>> walFuture = null;
        boolean cancelledUnadmitted = false;
        try {
            var submission = group.isEmpty()
                ? new SharedStorageEngine.OwnedBatchSubmission(CompletableFuture.completedFuture(null),
                    CompletableFuture.completedFuture(List.of()))
                : storage.submitOwnedBatchGroup(partition, group);
            walFuture = submission.durable();
            WalCapacityExceededException rejected = unadmittedCapacityFailure(submission.reserved());
            if (rejected != null && tracker.cancelUnadmittedTail(reservation, rejected)) {
                cancelledUnadmitted = true;
                throw rejected;
            }
            markWalReservation(scope, submission.reserved());
            if (walFuture.isDone()) {
                await(walFuture);
            }
            materializeLogicalMetadata(serialized);
        } catch (IOException | RuntimeException | Error failure) {
            if (!cancelledUnadmitted) tracker.fence(failure);
            if (walFuture == null) {
                materializedAndDurable.completeExceptionally(failure);
            } else {
                walFuture.whenComplete((ignored, error) -> materializedAndDurable.completeExceptionally(failure));
            }
            throw failure;
        }
        walFuture.whenComplete((ignored, failure) -> {
            if (failure == null) {
                materializedAndDurable.complete(null);
            } else {
                materializedAndDurable.completeExceptionally(failure);
            }
        });
        return reservation;
    }

    private static WalCapacityExceededException unadmittedCapacityFailure(CompletableFuture<Void> reserved) {
        if (!reserved.isCompletedExceptionally()) return null;
        try {
            reserved.join();
        } catch (CompletionException error) {
            Throwable cause = error;
            while (cause instanceof CompletionException && cause.getCause() != null) cause = cause.getCause();
            if (cause instanceof WalCapacityExceededException capacity) return capacity;
        }
        return null;
    }

    private static void markWalReservation(SharedAppendScope scope, CompletableFuture<Void> reserved) {
        if (scope != null) {
            scope.markReserved();
            scope.bindWalReservation(reserved);
        }
    }

    private List<SharedStorageEngine.OwnedDataBatch> batchesRequiringWal(
        List<KafkaRecordBatchAdapter.SerializedBatch> serialized
    ) throws IOException {
        List<SharedStorageEngine.OwnedDataBatch> appendGroup = null;
        for (KafkaRecordBatchAdapter.SerializedBatch batch : serialized) {
            if (!offsetIndex().canAppendOffset(batch.lastOffset())) {
                throw new LogSegmentOffsetOverflowException(this, batch.lastOffset());
            }
            if (!isRemoteDurable(batch)) {
                if (serialized.size() == 1) return List.of(batch.toOwnedDataBatch());
                if (appendGroup == null) appendGroup = new ArrayList<>(serialized.size());
                appendGroup.add(batch.toOwnedDataBatch());
            }
        }
        return appendGroup == null ? List.of() : appendGroup;
    }

    private void appendToWal(List<SharedStorageEngine.OwnedDataBatch> appendGroup) throws IOException {
        if (appendGroup.isEmpty()) return;
        var durable = storage.appendOwnedBatchGroup(partition, appendGroup);
        if (!WalAppendContext.isFollower()) {
            await(durable);
            return;
        }
        long start = System.nanoTime();
        try {
            await(durable);
        } finally {
            storage.walPipelineMetrics().record(WalPipelineMetrics.Stage.FOLLOWER_WAIT, System.nanoTime() - start);
        }
    }

    private void materializeLogicalMetadata(List<KafkaRecordBatchAdapter.SerializedBatch> serialized) throws IOException {
        int position = logicalSize;
        for (KafkaRecordBatchAdapter.SerializedBatch batch : serialized) {
            position = materializeLogicalBatch(batch, position);
        }
        logicalSize = position;
        lastModifiedMs = time.milliseconds();
    }

    private int materializeLogicalBatch(KafkaRecordBatchAdapter.SerializedBatch batch, int position) throws IOException {
        int batchSize = batch.sizeInBytes();
        BatchMetadata metadata = new BatchMetadata(
            batch.firstOffset(),
            batch.lastOffset(),
            position,
            batchSize,
            batch.maxTimestamp(),
            batch.leaderEpoch()
        );
        batches.put(batch.firstOffset(), metadata);

        if (firstBatchTimestamp == RecordBatch.NO_TIMESTAMP) {
            firstBatchTimestamp = batch.maxTimestamp();
        }
        if (batch.maxTimestamp() > maxTimestampAndOffset.timestamp()) {
            maxTimestampAndOffset = new TimestampOffset(batch.maxTimestamp(), batch.lastOffset());
        }
        if (bytesSinceLastIndexEntry > indexIntervalBytes) {
            offsetIndex().append(batch.lastOffset(), position);
            timeIndex().maybeAppend(maxTimestampAndOffset.timestamp(), maxTimestampAndOffset.offset());
            bytesSinceLastIndexEntry = 0;
        }

        bytesSinceLastIndexEntry = Math.addExact(bytesSinceLastIndexEntry, batchSize);
        lastOffset = Math.max(lastOffset, batch.lastOffset());
        latestLeaderEpoch = Math.max(latestLeaderEpoch, batch.leaderEpoch());
        return Math.addExact(position, batchSize);
    }

    private void validateLargestOffsetBeforeWal(
        long largestOffset,
        List<KafkaRecordBatchAdapter.SerializedBatch> serialized
    ) {
        // Match the prior post-append check's max-offset semantics, but do
        // the validation before any WAL group or logical index is modified.
        long actualLastOffset = lastOffset;
        for (KafkaRecordBatchAdapter.SerializedBatch batch : serialized) {
            actualLastOffset = Math.max(actualLastOffset, batch.lastOffset());
        }
        if (actualLastOffset != largestOffset) {
            throw new IllegalStateException(
                "Kafka append largest offset mismatch: expected=" + largestOffset +
                    ", actual=" + actualLastOffset);
        }
    }

    private boolean isRemoteDurable(KafkaRecordBatchAdapter.SerializedBatch batch) {
        var reference = storage.remoteIndex().findForAppend(partition, batch.firstOffset());
        if (reference.isEmpty()) {
            return false;
        }
        var range = reference.get().range();
        if (range.offsets().startOffset() != batch.firstOffset() ||
            range.offsets().endOffset() != Math.addExact(batch.lastOffset(), 1L) ||
            range.leaderEpoch() != batch.leaderEpoch() ||
            range.objectLength() != batch.sizeInBytes()) {
            return false;
        }
        CRC32C checksum = new CRC32C();
        checksum.update(batch.bytes());
        return range.checksum() == checksum.getValue();
    }

    @Override
    public int size() {
        return logicalSize;
    }

    @Override
    public TimestampOffset readMaxTimestampAndOffsetSoFar() {
        return maxTimestampAndOffset;
    }

    @Override
    public long maxTimestampSoFar() {
        return maxTimestampAndOffset.timestamp();
    }

    @Override
    public boolean shouldRoll(RollParams rollParams) throws IOException {
        boolean reachedRollMs = timeWaitedForRoll(rollParams.now(), rollParams.maxTimestampInMessages()) >
            rollParams.maxSegmentMs() - rollJitterMs();
        int size = logicalSize;
        return size > rollParams.maxSegmentBytes() - rollParams.messagesSize() ||
            (size > 0 && reachedRollMs) ||
            offsetIndex().isFull() ||
            timeIndex().isFull() ||
            !offsetIndex().canAppendOffset(rollParams.maxOffsetInMessages());
    }

    @Override
    public FileRecords.LogOffsetPosition translateOffset(long offset) {
        BatchMetadata metadata = findBatch(offset);
        if (metadata == null) {
            return null;
        }
        return new FileRecords.LogOffsetPosition(
            metadata.firstOffset,
            metadata.virtualPosition,
            metadata.sizeInBytes
        );
    }

    @Override
    public FetchDataInfo read(long startOffset, int maxSize, long maxPosition) throws IOException {
        // Producer-state rebuild requests the entire segment in one call and iterates batches.
        // Limiting the result to a Fetch-sized prefix would silently skip the rest of the segment.
        if (maxSize != Integer.MAX_VALUE) return super.read(startOffset, maxSize, maxPosition);
        BatchMetadata start = findBatch(startOffset);
        if (start == null) return null;
        List<BatchMetadata> entries = new ArrayList<>();
        int end = start.virtualPosition;
        for (BatchMetadata entry : batches.tailMap(start.firstOffset, true).values()) {
            if ((long) entry.virtualPosition + entry.sizeInBytes > maxPosition) break;
            entries.add(entry);
            end = Math.addExact(entry.virtualPosition, entry.sizeInBytes);
        }
        Records records = entries.isEmpty() ? MemoryRecords.EMPTY :
            new SharedRecoveryRecords(entries, start.virtualPosition, end);
        return new FetchDataInfo(offsetMetadata(start), records);
    }

    private final class SharedRecoveryRecords extends AbstractRecords {
        private final List<BatchMetadata> entries;
        private final int start;
        private final int end;

        private SharedRecoveryRecords(List<BatchMetadata> entries, int start, int end) {
            this.entries = entries;
            this.start = start;
            this.end = end;
        }

        @Override
        public int sizeInBytes() {
            return end - start;
        }

        @Override
        public Iterable<RecordBatch> batches() {
            return this::batchIterator;
        }

        @Override
        public AbstractIterator<RecordBatch> batchIterator() {
            return new AbstractIterator<>() {
                private final Iterator<BatchMetadata> iterator = entries.iterator();

                @Override
                protected RecordBatch makeNext() {
                    while (iterator.hasNext()) {
                        BatchMetadata entry = iterator.next();
                        if (entry.virtualPosition < start) continue;
                        if (entry.virtualPosition + entry.sizeInBytes > end) break;
                        try {
                            return load(entry).batch();
                        } catch (IOException failure) {
                            throw new UncheckedIOException(failure);
                        }
                    }
                    return allDone();
                }
            };
        }

        @Override
        public Records slice(int position, int size) {
            Objects.checkFromIndexSize(position, 0, sizeInBytes());
            if (size < 0) throw new IllegalArgumentException("Negative slice length");
            int from = start + position;
            return new SharedRecoveryRecords(entries, from, from + Math.min(size, end - from));
        }

        @Override
        public int writeTo(TransferableChannel channel, int position, int length) throws IOException {
            Objects.checkFromIndexSize(position, length, sizeInBytes());
            if (length == 0) return 0;
            for (BatchMetadata entry : entries) {
                int skip = start + position - entry.virtualPosition;
                if (skip >= entry.sizeInBytes) continue;
                return load(entry).records().writeTo(channel, skip, Math.min(length, entry.sizeInBytes - skip));
            }
            throw new IOException("Missing shared recovery batch at position " + (start + position));
        }

        private DecodedBatch load(BatchMetadata entry) throws IOException {
            return readStoredRecords(entry.firstOffset, entry.lastOffset, entry.leaderEpoch, entry.sizeInBytes);
        }
    }

    @Override
    public FetchDataInfo read(
        long startOffset,
        int maxSize,
        Optional<Long> maxPositionOpt,
        boolean minOneMessage
    ) throws IOException {
        if (maxSize < 0) {
            throw new IllegalArgumentException("Invalid max size " + maxSize + " for shared log read");
        }
        BatchMetadata start = findBatch(startOffset);
        if (start == null) {
            return null;
        }

        LogOffsetMetadata offsetMetadata = offsetMetadata(start);
        Optional<ReadWindow> window = readWindow(start, maxSize, maxPositionOpt, minOneMessage);
        if (window.isEmpty()) {
            return new FetchDataInfo(offsetMetadata, MemoryRecords.EMPTY);
        }
        if (window.get().firstEntryIncomplete()) {
            return new FetchDataInfo(offsetMetadata, MemoryRecords.EMPTY, true, Optional.empty());
        }

        SharedStorageEngine.BatchReadResult readResult = storage.readBatches(
            partition,
            start.firstOffset,
            window.get().maxBytes(),
            minOneMessage
        );
        return materializeFetch(offsetMetadata, readResult);
    }

    private LogOffsetMetadata offsetMetadata(BatchMetadata start) {
        return new LogOffsetMetadata(start.firstOffset, baseOffset(), start.virtualPosition);
    }

    private Optional<ReadWindow> readWindow(
        BatchMetadata start,
        int maxSize,
        Optional<Long> maxPositionOpt,
        boolean minOneMessage
    ) {
        if (maxSize == 0 || maxPositionOpt.isEmpty()) {
            return Optional.empty();
        }
        long maxPosition = Math.min(maxPositionOpt.get(), Integer.MAX_VALUE);
        if (start.virtualPosition >= maxPosition ||
            (long) start.virtualPosition + start.sizeInBytes > maxPosition) {
            return Optional.empty();
        }
        if (!minOneMessage && start.sizeInBytes > maxSize) {
            return Optional.of(new ReadWindow(0, true));
        }

        int allowedBytes = minOneMessage ? Math.max(maxSize, start.sizeInBytes) : maxSize;
        long positionBytes = maxPosition - start.virtualPosition;
        int maxBytes = (int) Math.min(allowedBytes, positionBytes);
        return Optional.of(new ReadWindow(maxBytes, false));
    }

    static FetchDataInfo materializeFetch(
        LogOffsetMetadata offsetMetadata,
        SharedStorageEngine.BatchReadResult readResult
    ) {
        if (readResult.batches().isEmpty()) {
            return new FetchDataInfo(offsetMetadata, MemoryRecords.EMPTY, readResult.firstBatchIncomplete(), Optional.empty());
        }
        if (readResult.reusableSingleBatch()) {
            // The cache owns an exact-sized immutable payload; keep that storage alive
            // through the returned records without copying it into a second buffer.
            ByteBuffer data = readResult.batches().get(0).slice().asReadOnlyBuffer();
            return new FetchDataInfo(offsetMetadata, MemoryRecords.readableRecords(data));
        }
        if (readResult.reusableRemoteBatches() && readResult.sizeInBytes() >= 64 * 1024 &&
            readResult.batches().size() <= 64) {
            return new FetchDataInfo(offsetMetadata, new SharedFetchRecords(readResult.batches(), readResult.sizeInBytes()));
        }
        ByteBuffer data = ByteBuffer.allocate(readResult.sizeInBytes());
        for (ByteBuffer batch : readResult.batches()) {
            data.put(batch.duplicate());
        }
        data.flip();
        return new FetchDataInfo(offsetMetadata, MemoryRecords.readableRecords(data));
    }

    @Override
    public OptionalLong fetchUpperBoundOffset(OffsetPosition startOffsetPosition, int fetchSize) {
        long upperPosition = (long) startOffsetPosition.position() + fetchSize;
        for (BatchMetadata metadata : batches.values()) {
            if (metadata.virtualPosition >= upperPosition) {
                return OptionalLong.of(metadata.firstOffset);
            }
        }
        return OptionalLong.empty();
    }

    @Override
    public int truncateTo(long offset) throws IOException {
        Map.Entry<Long, BatchMetadata> firstInvalid = firstBatchAtOrOverlapping(offset);
        if (firstInvalid == null) {
            return 0;
        }

        int oldSize = logicalSize;
        int newSize = firstInvalid.getValue().virtualPosition;
        await(storage.truncate(partition, Math.max(latestLeaderEpoch, 0), offset));

        batches.tailMap(firstInvalid.getKey(), true).clear();
        offsetIndex().truncateTo(offset);
        timeIndex().truncateTo(offset);
        txnIndex().truncateTo(offset);
        offsetIndex().resize(offsetIndex().maxIndexSize());
        timeIndex().resize(timeIndex().maxIndexSize());

        logicalSize = newSize;
        bytesSinceLastIndexEntry = 0;
        recomputeTailMetadata();
        if (logicalSize == 0) {
            createdMs = time.milliseconds();
            firstBatchTimestamp = RecordBatch.NO_TIMESTAMP;
        }
        return oldSize - newSize;
    }

    /** Local preflight only; this does not fence a later remote metadata COMMIT. */
    boolean hasRemoteBatchAtOrAfter(long offset) {
        return storage.remoteIndex().rangesFrom(partition, offset).hasNext();
    }

    @Override
    public long readNextOffset() {
        return lastOffset < baseOffset() ? baseOffset() : lastOffset + 1;
    }

    @Override
    public boolean hasOverflow() throws IOException {
        return lastOffset >= baseOffset() && !offsetIndex().canAppendOffset(lastOffset);
    }

    @Override
    public int recover(ProducerStateManager producerStateManager, LeaderEpochFileCache leaderEpochCache) throws IOException {
        offsetIndex().reset();
        timeIndex().reset();
        txnIndex().reset();
        int lastIndexPosition = 0;
        TimestampOffset recoveredMaxTimestamp = TimestampOffset.UNKNOWN;
        for (var stored : storage.storedBatches(
            partition,
            baseOffset(),
            nextLogicalSegmentBaseOffset(log().file().getParentFile())
        )) {
            BatchMetadata metadata = batches.get(stored.firstOffset());
            if (metadata == null) {
                throw new IOException(
                    "Missing recovered shared batch metadata at offset " + stored.firstOffset());
            }
            RecordBatch batch = readStoredBatch(stored);
            if (metadata.maxTimestamp > recoveredMaxTimestamp.timestamp()) {
                recoveredMaxTimestamp = new TimestampOffset(metadata.maxTimestamp, metadata.lastOffset);
            }
            if (metadata.virtualPosition - lastIndexPosition > indexIntervalBytes) {
                offsetIndex().append(metadata.lastOffset, metadata.virtualPosition);
                timeIndex().maybeAppend(recoveredMaxTimestamp.timestamp(), recoveredMaxTimestamp.offset());
                lastIndexPosition = metadata.virtualPosition;
            }
            if (batch.magic() >= RecordBatch.MAGIC_VALUE_V2) {
                int leaderEpoch = batch.partitionLeaderEpoch();
                if (leaderEpoch >= 0 &&
                    (leaderEpochCache.latestEpoch().isEmpty() || leaderEpoch > leaderEpochCache.latestEpoch().get())) {
                    leaderEpochCache.assign(leaderEpoch, batch.baseOffset());
                }
                updateProducerState(producerStateManager, batch);
            }
        }
        offsetIndex().trimToValidSize();
        if (maxTimestampAndOffset.timestamp() >= 0) {
            timeIndex().maybeAppend(maxTimestampAndOffset.timestamp(), maxTimestampAndOffset.offset(), true);
        }
        timeIndex().trimToValidSize();
        return 0;
    }

    @Override
    public void onBecomeInactiveSegment() throws IOException {
        if (maxTimestampAndOffset.timestamp() >= 0) {
            timeIndex().maybeAppend(maxTimestampAndOffset.timestamp(), maxTimestampAndOffset.offset(), true);
        }
        offsetIndex().trimToValidSize();
        timeIndex().trimToValidSize();
        log().trim();
    }

    @Override
    public long timeWaitedForRoll(long now, long messageTimestamp) {
        if (firstBatchTimestamp >= 0) {
            return messageTimestamp - firstBatchTimestamp;
        }
        return now - createdMs;
    }

    @Override
    public long getFirstBatchTimestamp() {
        return firstBatchTimestamp >= 0 ? firstBatchTimestamp : Long.MAX_VALUE;
    }

    @Override
    public Optional<FileRecords.TimestampAndOffset> findOffsetByTimestamp(long timestampMs, long startingOffset) throws IOException {
        BatchMetadata start = findBatch(startingOffset);
        if (start == null) {
            return Optional.empty();
        }
        for (BatchMetadata metadata : batches.tailMap(start.firstOffset, true).values()) {
            if (metadata.lastOffset < startingOffset || metadata.maxTimestamp < timestampMs) {
                continue;
            }
            ByteBuffer bytes = storage.readBatchBytes(partition, metadata.firstOffset)
                .orElseThrow(() -> new IOException(
                    "Shared batch missing from WAL and object storage for timestamp lookup at offset " +
                        metadata.firstOffset));
            MemoryRecords records = MemoryRecords.readableRecords(bytes);
            for (RecordBatch batch : records.batches()) {
                if (batch.timestampType() == TimestampType.LOG_APPEND_TIME && batch.maxTimestamp() >= timestampMs) {
                    for (Record record : batch) {
                        if (record.offset() >= startingOffset) {
                            return Optional.of(new FileRecords.TimestampAndOffset(
                                batch.maxTimestamp(), record.offset(), leaderEpoch(batch)));
                        }
                    }
                } else {
                    for (Record record : batch) {
                        if (record.offset() >= startingOffset && record.timestamp() >= timestampMs) {
                            return Optional.of(new FileRecords.TimestampAndOffset(
                                record.timestamp(), record.offset(), leaderEpoch(batch)));
                        }
                    }
                }
            }
        }
        return Optional.empty();
    }

    @Override
    public long lastModified() {
        return lastModifiedMs;
    }

    @Override
    public void setLastModified(long ms) throws IOException {
        lastModifiedMs = ms;
        super.setLastModified(ms);
    }

    private void restoreLogicalMetadata(File dir) throws IOException {
        long endOffsetExclusive = nextLogicalSegmentBaseOffset(dir);
        int position = 0;
        for (var stored : storage.storedBatches(partition, baseOffset(), endOffsetExclusive)) {
            if (stored.firstOffset() < baseOffset() || stored.lastOffset() >= endOffsetExclusive) {
                throw new IOException(
                    "Stored batch crosses shared logical segment boundary: base=" + baseOffset() +
                        ", end=" + endOffsetExclusive + ", batch=" + stored);
            }
            RecordBatch batch = readStoredBatch(stored);
            BatchMetadata metadata = new BatchMetadata(
                stored.firstOffset(),
                stored.lastOffset(),
                position,
                stored.payloadLength(),
                batch.maxTimestamp(),
                stored.leaderEpoch()
            );
            batches.put(stored.firstOffset(), metadata);
            position = Math.addExact(position, stored.payloadLength());
        }
        logicalSize = position;
        bytesSinceLastIndexEntry = 0;
        recomputeTailMetadata();
        long placeholderLastModified = log().file().lastModified();
        if (placeholderLastModified > 0) {
            lastModifiedMs = placeholderLastModified;
        }
    }

    // A RecordBatch retains its backing payload (possibly a whole remote block).
    // Keep only descriptors across iterations, never a collection of decoded batches.
    private record DecodedBatch(MemoryRecords records, RecordBatch batch) { }

    private RecordBatch readStoredBatch(SharedStorageEngine.StoredBatchMetadata metadata) throws IOException {
        return readStoredRecords(metadata.firstOffset(), metadata.lastOffset(), metadata.leaderEpoch(),
            metadata.payloadLength()).batch();
    }

    private DecodedBatch readStoredRecords(long firstOffset, long lastOffset, int leaderEpoch, int size) throws IOException {
        ByteBuffer payload = storage.readBatchBytes(partition, firstOffset)
            .orElseThrow(() -> new IOException(
                "Shared batch payload is unavailable from both WAL and object storage at offset " + firstOffset));
        if (payload.remaining() != size) {
            throw new IOException(
                "Shared batch payload length mismatch at " + firstOffset + ": expected=" + size + ", actual=" + payload.remaining());
        }
        MemoryRecords records = MemoryRecords.readableRecords(payload.slice());
        Iterator<? extends RecordBatch> iterator = records.batches().iterator();
        if (!iterator.hasNext()) {
            throw new IOException("Shared DATA entry contains no Kafka RecordBatch at " + firstOffset);
        }
        RecordBatch batch = iterator.next();
        if (iterator.hasNext()) {
            throw new IOException("Shared DATA entry contains multiple Kafka RecordBatches at " + firstOffset);
        }
        batch.ensureValid();
        if (batch.sizeInBytes() != size || batch.baseOffset() != firstOffset ||
            batch.lastOffset() != lastOffset || batch.partitionLeaderEpoch() != leaderEpoch) {
            throw new IOException("Shared Kafka RecordBatch metadata mismatch at " + firstOffset);
        }
        return new DecodedBatch(records, batch);
    }

    private long nextLogicalSegmentBaseOffset(File dir) throws IOException {
        try (Stream<Path> paths = Files.list(dir.toPath())) {
            return paths
                .filter(Files::isRegularFile)
                .map(Path::toFile)
                .filter(LogFileUtils::isLogFile)
                .mapToLong(LogFileUtils::offsetFromFile)
                .filter(offset -> offset > baseOffset())
                .min()
                .orElse(Long.MAX_VALUE);
        }
    }

    private void updateProducerState(ProducerStateManager producerStateManager, RecordBatch batch) throws IOException {
        if (batch.hasProducerId()) {
            ProducerAppendInfo appendInfo = producerStateManager.prepareUpdate(batch.producerId(), AppendOrigin.REPLICATION);
            Optional<CompletedTxn> completedTxn = appendInfo.append(batch, Optional.empty());
            producerStateManager.update(appendInfo);
            if (completedTxn.isPresent()) {
                CompletedTxn txn = completedTxn.get();
                long lastStableOffset = producerStateManager.lastStableOffset(txn);
                updateTxnIndex(txn, lastStableOffset);
                producerStateManager.completeTxn(txn);
            }
        }
        producerStateManager.updateMapEndOffset(batch.lastOffset() + 1);
    }

    private BatchMetadata findBatch(long offset) {
        Map.Entry<Long, BatchMetadata> floor = batches.floorEntry(offset);
        if (floor != null && floor.getValue().lastOffset >= offset) {
            return floor.getValue();
        }
        Map.Entry<Long, BatchMetadata> ceiling = batches.ceilingEntry(offset);
        return ceiling == null ? null : ceiling.getValue();
    }

    private Map.Entry<Long, BatchMetadata> firstBatchAtOrOverlapping(long offset) {
        Map.Entry<Long, BatchMetadata> floor = batches.floorEntry(offset);
        if (floor != null && floor.getValue().lastOffset >= offset) {
            return floor;
        }
        return batches.ceilingEntry(offset);
    }

    private void recomputeTailMetadata() {
        if (batches.isEmpty()) {
            lastOffset = baseOffset() - 1;
            maxTimestampAndOffset = TimestampOffset.UNKNOWN;
            latestLeaderEpoch = RecordBatch.NO_PARTITION_LEADER_EPOCH;
            firstBatchTimestamp = RecordBatch.NO_TIMESTAMP;
            return;
        }
        BatchMetadata last = batches.lastEntry().getValue();
        lastOffset = last.lastOffset;
        maxTimestampAndOffset = TimestampOffset.UNKNOWN;
        latestLeaderEpoch = RecordBatch.NO_PARTITION_LEADER_EPOCH;
        firstBatchTimestamp = batches.firstEntry().getValue().maxTimestamp;
        for (BatchMetadata metadata : batches.values()) {
            if (metadata.maxTimestamp > maxTimestampAndOffset.timestamp()) {
                maxTimestampAndOffset = new TimestampOffset(metadata.maxTimestamp, metadata.lastOffset);
            }
            latestLeaderEpoch = Math.max(latestLeaderEpoch, metadata.leaderEpoch);
        }
    }

    private static Optional<Integer> leaderEpoch(RecordBatch batch) {
        return batch.partitionLeaderEpoch() >= 0
            ? Optional.of(batch.partitionLeaderEpoch())
            : Optional.empty();
    }

    private static <T> T await(CompletableFuture<T> future) throws IOException {
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for shared WAL durability", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof IOException ioException) {
                throw ioException;
            }
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new IOException("Shared WAL append failed", cause);
        }
    }

    private record ReadWindow(int maxBytes, boolean firstEntryIncomplete) {
    }

    private record BatchMetadata(
        long firstOffset,
        long lastOffset,
        int virtualPosition,
        int sizeInBytes,
        long maxTimestamp,
        int leaderEpoch
    ) {
    }
}
