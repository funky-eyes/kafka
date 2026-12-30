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

import org.apache.kafka.storage.internals.shared.metadata.OffsetRange;
import org.apache.kafka.storage.internals.shared.metadata.RemoteObjectIndex;
import org.apache.kafka.storage.internals.shared.metadata.SharedObjectMetadata;
import org.apache.kafka.storage.internals.shared.metadata.SharedObjectRange;
import org.apache.kafka.storage.internals.shared.metadata.SharedPartitionId;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32C;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

class FileChannelWalIoBackendTest {

    @TempDir
    Path tempDir;

    @Test
    void createForceReadReopenAndTruncatePreservePositionalContract() throws Exception {
        Path path = tempDir.resolve("wal-unit");
        try (WalIoBackend backend = new FileChannelWalIoBackend()) {
            try (WalIoBackend.Handle handle = backend.create(path)) {
                assertEquals(3, handle.write(ByteBuffer.wrap(new byte[] {1, 2, 3}), 0));
                assertEquals(2, handle.write(ByteBuffer.wrap(new byte[] {8, 9}), 5));
                handle.force();
                assertEquals(7, handle.size());
            }

            assertEquals(7, backend.size(path));
            try (WalIoBackend.Handle handle = backend.openRead(path)) {
                ByteBuffer bytes = ByteBuffer.allocate(7);
                assertEquals(7, handle.read(bytes, 0));
                assertArrayEquals(new byte[] {1, 2, 3, 0, 0, 8, 9}, bytes.array());
            }

            try (WalIoBackend.Handle handle = backend.reopen(path)) {
                handle.truncate(3);
                handle.force();
            }
            assertEquals(3, backend.size(path));
        }
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    void alignedDirectWritesHonorPositionsAndFallback() throws Exception {
        int page = 4096;
        ByteBuffer buffer = ByteBuffer.allocateDirect(4 * page).alignedSlice(page);
        try (var handle = FileChannelWalIoBackend.direct().create(tempDir.resolve("direct"))) {
            assertEquals(page, handle.preferredWriteAlignment());
            handle.preallocate(2L * page);
            buffer.putInt(page, 42);
            ByteBuffer source = buffer.asReadOnlyBuffer().position(page).limit(2 * page);
            assertThrows(IOException.class, () -> handle.write(source, 1));
            assertThrows(IOException.class, () -> handle.write(source.duplicate().limit(2 * page - 1), 0));
            assertEquals(page, handle.write(source, 0));
            assertFalse(source.hasRemaining());

            // The offset and length are legal, but the source address requires the staging buffer.
            buffer.putInt(1, 99);
            ByteBuffer unaligned = buffer.asReadOnlyBuffer().position(1).limit(1 + page);
            assertEquals(page, handle.write(unaligned, page));
            assertFalse(unaligned.hasRemaining());
            handle.force();
            ByteBuffer result = ByteBuffer.allocate(2 * page);
            assertEquals(2 * page, handle.read(result, 0));
            assertEquals(42, result.getInt(0));
            assertEquals(99, result.getInt(page));
        }
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    void alignedDirectReadsHonorPositionsAndFallback() throws Exception {
        int page = 4096;
        try (var handle = FileChannelWalIoBackend.direct().create(tempDir.resolve("direct-read"))) {
            assertEquals(page, handle.preferredReadAlignment());
            handle.preallocate(2L * page);
            assertEquals(page, handle.write(ByteBuffer.allocate(page).putInt(0, 42), page));
            handle.force();
            ByteBuffer dst = ByteBuffer.allocateDirect(4 * page).alignedSlice(page).position(page).limit(2 * page);
            assertThrows(IOException.class, () -> handle.read(dst, 1));
            assertThrows(IOException.class, () -> handle.read(dst.duplicate().limit(2 * page - 1), page));
            assertThrows(IllegalArgumentException.class, () -> handle.read(dst.asReadOnlyBuffer(), page));
            assertEquals(page, handle.read(dst, page));
            assertEquals(2 * page, dst.position());
            assertEquals(42, dst.getInt(page));

            // A legal transfer with an unaligned address still needs the staging buffer.
            dst.position(1).limit(1 + page);
            assertEquals(page, handle.read(dst, page));
            assertEquals(1 + page, dst.position());
            assertEquals(42, dst.getInt(1));
        }
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    void alignedTransfersSplitAtOneMiBAndRestoreTheCallerLimit() throws Exception {
        int page = 4096;
        int chunk = 1024 * 1024;
        int bytes = chunk + 17 * page;
        var source = ByteBuffer.allocateDirect(bytes + 2 * page).alignedSlice(page);
        source.putInt(page, 41).putInt(page + chunk, 42).putInt(page + bytes - 4, 43);
        var src = source.asReadOnlyBuffer().position(page).limit(page + bytes);
        var dst = ByteBuffer.allocateDirect(bytes + 2 * page).alignedSlice(page).position(page).limit(page + bytes);
        var handle = FileChannelWalIoBackend.direct().create(tempDir.resolve("large-direct"));
        try (handle) {
            handle.preallocate(bytes);
            assertThrows(IOException.class, () -> handle.write(src.duplicate().limit(src.limit() - 1), 0));
            assertThrows(IOException.class, () -> handle.read(dst.duplicate().limit(dst.limit() - 1), 0));
            assertEquals(chunk, handle.write(src, 0));
            assertEquals(page + chunk, src.position());
            assertEquals(page + bytes, src.limit());
            assertEquals(bytes - chunk, handle.write(src, chunk));
            handle.force();
            assertEquals(chunk, handle.read(dst, 0));
            assertEquals(page + chunk, dst.position());
            assertEquals(page + bytes, dst.limit());
            assertEquals(bytes - chunk, handle.read(dst, chunk));
            assertFalse(src.hasRemaining());
            assertFalse(dst.hasRemaining());
            assertEquals(src.position(page), dst.position(page));
            assertEquals(-1, handle.read(dst, bytes));
            assertEquals(page, dst.position());
            assertEquals(page + bytes, dst.limit());
        }
        assertThrows(ClosedChannelException.class, () -> handle.read(dst, 0));
        assertThrows(ClosedChannelException.class, () -> handle.write(src, 0));
        assertEquals(page, dst.position());
        assertEquals(page, src.position());
        assertEquals(page + bytes, dst.limit());
        assertEquals(page + bytes, src.limit());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void remoteReclaimReusesAlignedReads(boolean aligned) throws Exception {
        int page = 4096;
        int limit = (1024 + 68) * 1024;
        int capacity = limit + 5 * page;
        long start = CoordinatedRingWalAdapter.BANKED_METADATA_BYTES;
        try (var backend = new FileChannelWalIoBackend(); var io = backend.create(tempDir.resolve("reclaim"))) {
            assertEquals(0, io.preferredReadAlignment());
            io.preallocate(start + capacity);
            var checkpoint = BlockRingCheckpoint.initialize(io, page, capacity, 7, 8);
            var allocator = new BlockRingAllocator(capacity, page);
            var reader = mock(WalIoBackend.Handle.class);
            doReturn(aligned ? page : 0).when(reader).preferredReadAlignment();
            var writer = new ParallelRingBlockWriter(io, allocator, start, capacity, page, 7, 8, 1, 8);
            try (var coordinator = new RingBlockCommitCoordinator(allocator, checkpoint, writer, reader, start,
                    new BlockRingRecovery.Scan(List.of(), -1), page, capacity, 7, 8)) {
                var index = new RemoteObjectIndex();
                var policy = new RemoteCoverageWalReclaimPolicy(index);
                // Two pages, one page, then a block larger than the reuse limit. A final
                // append ensures all preceding publication callbacks have finished.
                for (var record : List.of(coveredData(index, 0, page), coveredData(index, 1, 1),
                        coveredData(index, 2, limit), WalRecord.truncate(1, 2, 0, 1, 3))) {
                    coordinator.appendGroups(List.of(List.of(record))).get(10, TimeUnit.SECONDS);
                }
                doReturn(0).when(reader).read(any(), anyLong());
                assertThrows(IOException.class, () -> coordinator.reclaim(policy, page));
                doAnswer(call -> {
                    ByteBuffer dst = call.getArgument(0);
                    int read = io.read(dst, call.getArgument(1));
                    dst.put(AlignedWalBlockCodec.HEADER_BYTES, (byte) 0);
                    return read;
                }).when(reader).read(any(), anyLong());
                assertThrows(WalCorruptionException.class, () -> coordinator.reclaim(policy, page));
                assertEquals(0, checkpoint.current().head());

                List<ByteBuffer> reads = new ArrayList<>();
                doAnswer(call -> {
                    ByteBuffer dst = call.getArgument(0);
                    if (dst.position() == 0) reads.add(dst);
                    int originalLimit = dst.limit();
                    // Split every multi-page block into legal page-sized transfers.
                    dst.limit(Math.min(originalLimit, dst.position() + page));
                    try {
                        return io.read(dst, call.getArgument(1));
                    } finally {
                        dst.limit(originalLimit);
                    }
                }).when(reader).read(any(), anyLong());
                assertEquals(0, coordinator.reclaim((record, location) -> false, page));
                assertFalse(reads.get(0).isDirect(), "external policies do not borrow the scratch buffer");
                reads.clear();
                long expected = capacity - page;
                assertEquals(expected, coordinator.reclaim(policy, expected));
                assertEquals(3, reads.size());
                assertEquals(aligned, reads.get(0).isDirect());
                assertEquals(aligned, reads.get(1).isDirect());
                if (aligned) {
                    assertSame(reads.get(0), reads.get(1));
                    assertEquals(0, reads.get(0).alignmentOffset(0, page));
                    assertEquals(limit, reads.get(0).capacity());
                }
                assertFalse(reads.get(2).isDirect());
                assertEquals(expected, checkpoint.current().head());
            }
        }
    }

    private static RingBlockCommitCoordinator readCoordinator(WalIoBackend.Handle io, WalIoBackend.Handle reader,
                                                               int capacity) throws IOException {
        int page = 4096;
        long start = CoordinatedRingWalAdapter.BANKED_METADATA_BYTES;
        io.preallocate(start + capacity);
        var checkpoint = BlockRingCheckpoint.initialize(io, page, capacity, 7, 8);
        var allocator = new BlockRingAllocator(capacity, page);
        var writer = new ParallelRingBlockWriter(io, allocator, start, capacity, page, 7, 8, 1, 8);
        return new RingBlockCommitCoordinator(allocator, checkpoint, writer, reader, start,
            new BlockRingRecovery.Scan(List.of(), -1), page, capacity, 7, 8);
    }

    private static long appendForSelection(RingBlockCommitCoordinator coordinator, WalRecord data) throws Exception {
        return coordinator.appendGroups(List.of(List.of(data))).get(10, TimeUnit.SECONDS).get(0).get(0).offset();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 4096, 8192})
    void singleAndBatchSelectionReuseOnlyEligibleBlocksAndReturnOwnedPayloads(int preferred) throws Exception {
        int page = 4096;
        int limit = (1024 + 68) * 1024;
        var reader = mock(WalIoBackend.Handle.class);
        doReturn(preferred).when(reader).preferredReadAlignment();
        try (var backend = new FileChannelWalIoBackend();
             var io = backend.create(tempDir.resolve("selection"));
             var coordinator = readCoordinator(io, reader, limit + 5 * page)) {
            var index = new RemoteObjectIndex();
            var first = coveredData(index, 0, page);
            var second = coveredData(index, 1, 7);
            long a = appendForSelection(coordinator, first);
            long b = appendForSelection(coordinator, second);
            long large = appendForSelection(coordinator, coveredData(index, 2, limit));
            List<ByteBuffer> reads = new ArrayList<>();
            doAnswer(call -> {
                ByteBuffer dst = call.getArgument(0);
                if (dst.position() == 0) reads.add(dst);
                int originalLimit = dst.limit();
                dst.limit(Math.min(originalLimit, dst.position() + page));
                try {
                    return io.read(dst, call.getArgument(1));
                } finally {
                    dst.limit(originalLimit);
                }
            }).when(reader).read(any(), anyLong());

            var single = coordinator.read(a);
            var batch = coordinator.readBatch(List.of(b, a, b));
            assertEquals(limit, coordinator.read(large).record().payload().remaining());
            assertEquals(4, reads.size());
            for (int i = 0; i < 3; i++) assertEquals(preferred == page, reads.get(i).isDirect());
            if (preferred == page) {
                assertSame(reads.get(0), reads.get(1));
                assertSame(reads.get(0), reads.get(2));
                assertEquals(0, reads.get(0).alignmentOffset(0, page));
                assertEquals(limit, reads.get(0).capacity());
            }
            assertFalse(reads.get(3).isDirect());
            for (ByteBuffer buffer : reads) buffer.clear().put(new byte[Math.min(2 * page, buffer.capacity())]);
            assertEquals(first.payload(), single.record().payload());
            assertFalse(single.record().payload().isDirect());
            assertEquals(second.payload(), batch.get(0).record().payload());
            assertEquals(first.payload(), batch.get(1).record().payload());
            assertEquals(second.payload(), batch.get(2).record().payload());
            assertEquals(7, batch.get(0).record().payload().capacity());
        }
    }

    @Test
    void selectionAndReclaimReuseTheLargestAlignedBlockAcrossShortReads() throws Exception {
        int page = 4096;
        int limit = (1024 + 68) * 1024;
        int payload = limit - AlignedWalBlockCodec.HEADER_BYTES - 2 * WalRecordCodec.HEADER_BYTES;
        var reader = mock(WalIoBackend.Handle.class);
        doReturn(page).when(reader).preferredReadAlignment();
        try (var backend = new FileChannelWalIoBackend();
             var io = backend.create(tempDir.resolve("large-selection"));
             var coordinator = readCoordinator(io, reader, limit + page)) {
            var index = new RemoteObjectIndex();
            var record = coveredData(index, 0, payload);
            long address = appendForSelection(coordinator, record);
            appendForSelection(coordinator, WalRecord.truncate(1, 2, 0, 1, 1));
            List<Integer> positions = new ArrayList<>();
            doAnswer(call -> {
                ByteBuffer dst = call.getArgument(0);
                assertTrue(dst.isDirect());
                assertEquals(0, dst.alignmentOffset(dst.position(), page));
                positions.add(dst.position());
                int originalLimit = dst.limit();
                dst.limit(Math.min(originalLimit, dst.position() + 1024 * 1024));
                try {
                    return io.read(dst, call.getArgument(1));
                } finally {
                    dst.limit(originalLimit);
                }
            }).when(reader).read(any(), anyLong());
            var selected = coordinator.read(address);
            assertEquals(limit, coordinator.reclaim(new RemoteCoverageWalReclaimPolicy(index), limit));
            assertEquals(List.of(0, 1024 * 1024, 0, 1024 * 1024), positions);
            assertEquals(record.payload(), selected.record().payload());
            assertFalse(selected.record().payload().isDirect());
        }
    }

    @Test
    void shortReadCorruptionAndMissReturnTheSlotAndReleaseThePin() throws Exception {
        int page = 4096;
        var reader = mock(WalIoBackend.Handle.class);
        doReturn(page).when(reader).preferredReadAlignment();
        try (var backend = new FileChannelWalIoBackend();
             var io = backend.create(tempDir.resolve("selection-failure"));
             var coordinator = readCoordinator(io, reader, 4 * page)) {
            var index = new RemoteObjectIndex();
            var data = coveredData(index, 0, 7);
            long offset = appendForSelection(coordinator, data);
            appendForSelection(coordinator, WalRecord.truncate(1, 2, 0, 1, 1));
            List<ByteBuffer> reads = new ArrayList<>();
            doAnswer(call -> {
                ByteBuffer dst = call.getArgument(0);
                reads.add(dst);
                if (reads.size() == 1) return 0;
                int read = io.read(dst, call.getArgument(1));
                if (reads.size() == 2) {
                    int position = AlignedWalBlockCodec.HEADER_BYTES + WalRecordCodec.HEADER_BYTES;
                    dst.put(position, (byte) (dst.get(position) ^ 1));
                }
                return read;
            }).when(reader).read(any(), anyLong());
            assertThrows(IOException.class, () -> coordinator.read(offset));
            assertThrows(WalCorruptionException.class, () -> coordinator.readBatch(List.of(offset)));
            assertThrows(IOException.class, () -> coordinator.readBatch(List.of(offset + 1)));
            assertEquals(data.payload(), coordinator.read(offset).record().payload());
            assertEquals(4, reads.size());
            assertTrue(reads.get(0).isDirect());
            for (ByteBuffer buffer : reads) assertSame(reads.get(0), buffer);
            assertEquals(page, coordinator.reclaim(new RemoteCoverageWalReclaimPolicy(index), page));
            assertNotSame(reads.get(0), reads.get(4));
        }
    }

    @Test
    void aThirdConcurrentSelectionFallsBackWithoutWaitingForTheDirectBuffers() throws Exception {
        int page = 4096;
        var reader = mock(WalIoBackend.Handle.class);
        doReturn(page).when(reader).preferredReadAlignment();
        try (var backend = new FileChannelWalIoBackend();
             var io = backend.create(tempDir.resolve("selection-concurrent"));
             var coordinator = readCoordinator(io, reader, 4 * page)) {
            var data = coveredData(new RemoteObjectIndex(), 0, 7);
            long offset = appendForSelection(coordinator, data);
            var entered = new CountDownLatch(2);
            var release = new CountDownLatch(1);
            var reads = new CopyOnWriteArrayList<ByteBuffer>();
            doAnswer(call -> {
                ByteBuffer dst = call.getArgument(0);
                reads.add(dst);
                if (dst.isDirect()) {
                    entered.countDown();
                    if (!release.await(10, TimeUnit.SECONDS)) throw new IOException("timed out waiting to read");
                }
                return io.read(dst, call.getArgument(1));
            }).when(reader).read(any(), anyLong());
            var pool = Executors.newFixedThreadPool(3);
            try {
                var first = pool.submit(() -> coordinator.read(offset));
                var second = pool.submit(() -> coordinator.readBatch(List.of(offset)));
                assertTrue(entered.await(10, TimeUnit.SECONDS));
                assertNotSame(reads.get(0), reads.get(1));
                var third = pool.submit(() -> coordinator.read(offset));
                assertEquals(data.payload(), third.get(5, TimeUnit.SECONDS).record().payload());
                assertFalse(reads.get(2).isDirect());
                release.countDown();
                assertEquals(data.payload(), first.get(10, TimeUnit.SECONDS).record().payload());
                assertEquals(data.payload(), second.get(10, TimeUnit.SECONDS).get(0).record().payload());
                assertEquals(data.payload(), coordinator.read(offset).record().payload());
                assertTrue(reads.get(3) == reads.get(0) || reads.get(3) == reads.get(1));
            } finally {
                release.countDown();
                pool.shutdownNow();
                assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            }
        }
    }

    private static WalRecord coveredData(RemoteObjectIndex index, int offset, int size) {
        byte[] data = new byte[size];
        Arrays.fill(data, (byte) (offset + 1));
        CRC32C crc = new CRC32C();
        crc.update(data, 0, size);
        var range = new SharedObjectRange(new SharedPartitionId(1, 2, 0), new OffsetRange(offset, offset + 1),
            1, 0, size, crc.getValue());
        index.add(new SharedObjectMetadata(offset + 1, size, crc.getValue(), List.of(range)));
        return WalRecord.data(1, 2, 0, 1, offset, offset, data);
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    void alignedRingWritesKeepWrapAndDataSeparate() throws Exception {
        int page = 4096;
        int capacity = 4 * page;
        Path path = tempDir.resolve("wrap");
        byte[] payload = new byte[page + 1];
        Arrays.fill(payload, (byte) 0x5a);
        try (var backend = FileChannelWalIoBackend.direct();
             var wal = CoordinatedRingWalAdapter.createWithBankedCheckpoints(
                 path, backend, capacity, 2 * page, 0, 8, capacity)) {
            wal.append(WalRecord.data(1, 2, 0, 1, 0, 0, new byte[page])).get(10, TimeUnit.SECONDS);
            wal.append(WalRecord.data(1, 2, 0, 1, 1, 1, new byte[] {7})).get(10, TimeUnit.SECONDS);
            assertEquals(2L * page, wal.reclaim((record, location) -> record.firstOffset() == 0));
            // One page remains at the physical end. The writer encodes the two-page
            // block before staging its wrap marker, then writes the block at the start.
            wal.append(WalRecord.data(1, 2, 0, 1, 2, 2, payload)).get(10, TimeUnit.SECONDS);
            assertEquals(capacity, wal.usedBytes());
        }
        try (var backend = FileChannelWalIoBackend.direct();
             var wal = CoordinatedRingWalAdapter.reopenByFileSize(path, backend,
                 capacity + CoordinatedRingWalAdapter.BANKED_METADATA_BYTES, 0, 8, capacity)) {
            List<Long> offsets = new ArrayList<>();
            wal.replay((record, location) -> {
                offsets.add(record.firstOffset());
                if (record.firstOffset() == 2) assertEquals(ByteBuffer.wrap(payload), record.payload());
            });
            assertEquals(List.of(1L, 2L), offsets);
        }
    }

    @Test
    void preallocationMaterializesFreshFileBeforePublication() throws Exception {
        Path path = tempDir.resolve("preallocated");
        long capacity = 2L * 1024L * 1024L + 17L;
        try (WalIoBackend backend = new FileChannelWalIoBackend();
             WalIoBackend.Handle handle = backend.create(path)) {
            assertTrue(backend.supportsPreallocation());
            handle.preallocate(capacity);
            handle.force();
            assertEquals(capacity, handle.size());

            ByteBuffer first = ByteBuffer.allocate(1);
            ByteBuffer last = ByteBuffer.allocate(1);
            assertEquals(1, handle.read(first, 0L));
            assertEquals(1, handle.read(last, capacity - 1L));
            assertArrayEquals(new byte[] {0}, first.array());
            assertArrayEquals(new byte[] {0}, last.array());
        }
    }

    @Test
    void preallocationRejectsNonEmptyPhysicalUnit() throws Exception {
        Path path = tempDir.resolve("non-empty-preallocation");
        try (WalIoBackend backend = new FileChannelWalIoBackend();
             WalIoBackend.Handle handle = backend.create(path)) {
            assertEquals(1, handle.write(ByteBuffer.wrap(new byte[] {1}), 0L));
            IOException failure = assertThrows(IOException.class, () -> handle.preallocate(1024L));
            assertTrue(failure.getMessage().contains("newly-created empty file"));
        }
    }

    @Test
    void createIsExclusiveAndCapabilitiesMatchPortableFileChannelSemantics() throws Exception {
        Path path = tempDir.resolve("exclusive");
        try (WalIoBackend backend = new FileChannelWalIoBackend();
             WalIoBackend.Handle ignored = backend.create(path)) {
            assertThrows(FileAlreadyExistsException.class, () -> backend.create(path));
            assertTrue(backend.supportsPreallocation());
            assertFalse(backend.supportsDirectIo());
        }
    }

    @Test
    void sealForcesAndClosesThePhysicalUnit() throws Exception {
        Path path = tempDir.resolve("sealed");
        try (WalIoBackend backend = new FileChannelWalIoBackend()) {
            WalIoBackend.Handle handle = backend.create(path);
            assertEquals(1, handle.write(ByteBuffer.wrap(new byte[] {7}), 0));
            handle.seal();
            assertThrows(ClosedChannelException.class,
                () -> handle.write(ByteBuffer.wrap(new byte[] {8}), 1));

            try (WalIoBackend.Handle reopened = backend.openRead(path)) {
                ByteBuffer byteBuffer = ByteBuffer.allocate(1);
                assertEquals(1, reopened.read(byteBuffer, 0));
                assertArrayEquals(new byte[] {7}, byteBuffer.array());
            }
        }
    }
}
