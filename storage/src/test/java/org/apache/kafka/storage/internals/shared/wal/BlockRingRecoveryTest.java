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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.zip.CRC32C;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class BlockRingRecoveryTest {
    private static final int PAGE = 4096;
    private static final int DATA_START = 3 * PAGE;
    private static final int CAPACITY = 6 * PAGE;
    private static final int HEAD = 4 * PAGE;
    private static final int TAIL = 8 * PAGE;

    @ParameterizedTest
    @ValueSource(ints = {113, PAGE})
    void committedScanKeepsOnlyBlockMetadataAndReadsEachSectorOnce(int readLimit) throws Exception {
        // A one-page block, one page of wrap padding and a two-page block with two groups.
        var io = new ReadOnlyImage(image(6), readLimit);
        var scan = BlockRingRecovery.scan(io, DATA_START, CAPACITY, PAGE, HEAD, TAIL, 3, 6, 7, 8);
        assertEquals(List.of(
            new BlockRingRecovery.RecoveredBlock(HEAD, HEAD, 5 * PAGE, 4),
            new BlockRingRecovery.RecoveredBlock(5 * PAGE, CAPACITY, TAIL, 6)), scan.blocks());
        assertEquals(6, scan.lastGroup());
        assertEquals(TAIL - HEAD, io.bytesRead);
        if (readLimit == PAGE) assertEquals(4, io.reads);
        var allocator = BlockRingAllocator.recover(CAPACITY, PAGE, HEAD, TAIL, scan);
        assertEquals(TAIL, allocator.committedTail());
        assertEquals(TAIL - HEAD, allocator.usedBytes());
    }

    @Test
    void committedScanChecksEveryGroupAndSector() {
        // The final group matches the checkpoint, but there is a gap inside the last block.
        assertThrows(IOException.class, () -> BlockRingRecovery.scan(
            new ReadOnlyImage(image(7), PAGE), DATA_START, CAPACITY, PAGE, HEAD, TAIL, 3, 7, 7, 8));
        // The first group must also follow the retired group at the start of the scan.
        assertThrows(IOException.class, () -> BlockRingRecovery.scan(
            new ReadOnlyImage(image(6), PAGE), DATA_START, CAPACITY, PAGE, HEAD, TAIL, 2, 6, 7, 8));
        for (int offset : List.of(HEAD + 80, 5 * PAGE + 80, PAGE + 2)) {
            var damaged = image(6);
            int index = DATA_START + offset;
            damaged.put(index, (byte) (damaged.get(index) ^ 1));
            assertThrows(IOException.class, () -> BlockRingRecovery.scan(
                new ReadOnlyImage(damaged, PAGE), DATA_START, CAPACITY, PAGE, HEAD, TAIL, 3, 6, 7, 8));
        }
    }

    @Test
    void committedScanValidatesRecordCrcWhenBlockCrcMatches() {
        var data = image(6);
        ByteBuffer block = data.slice(DATA_START, 2 * PAGE);
        block.put(PAGE + 2, (byte) 1);
        int checksumOffset = AlignedWalBlockCodec.CRC_OFFSET;
        CRC32C crc = new CRC32C();
        crc.update(block.slice(0, checksumOffset));
        int rest = checksumOffset + Integer.BYTES;
        crc.update(block.slice(rest, block.limit() - rest));
        block.putInt(checksumOffset, (int) crc.getValue());
        assertThrows(WalCorruptionException.class, () -> BlockRingRecovery.scan(
            new ReadOnlyImage(data, PAGE), DATA_START, CAPACITY, PAGE, HEAD, TAIL, 3, 6, 7, 8));
    }

    @Test
    void committedScanStopsAtPartialReadWithoutAdvancing() {
        var io = new ReadOnlyImage(image(6).limit(DATA_START + PAGE + 1), PAGE);
        assertThrows(IOException.class, () -> BlockRingRecovery.scan(
            io, DATA_START, CAPACITY, PAGE, CAPACITY, TAIL, 4, 6, 7, 8));
        assertEquals(PAGE + 1, io.bytesRead);
    }

    private static ByteBuffer image(long lastGroup) {
        var data = ByteBuffer.allocate(DATA_START + CAPACITY);
        data.position(DATA_START + HEAD).put(AlignedWalBlockCodec.encode(HEAD, 7, 8, PAGE,
            List.of(new AlignedWalBlockCodec.Group(4, List.of(WalRecord.data(1, 2, 0, 1, 0, 0, new byte[1]))))));
        data.put(BlockRingRecovery.padding(5 * PAGE, PAGE, 7, 8, PAGE, CAPACITY));
        data.position(DATA_START).put(AlignedWalBlockCodec.encode(CAPACITY, 7, 8, PAGE, List.of(
            new AlignedWalBlockCodec.Group(5, List.of(WalRecord.data(1, 2, 0, 1, 1, 1, new byte[PAGE]))),
            new AlignedWalBlockCodec.Group(lastGroup, List.of(WalRecord.truncate(1, 2, 0, 1, 2))))));
        return data.clear();
    }

    private static final class ReadOnlyImage implements WalIoBackend.Handle {
        private final ByteBuffer data;
        private final int readLimit;
        private int reads;
        private int bytesRead;

        private ReadOnlyImage(ByteBuffer data, int readLimit) {
            this.data = data;
            this.readLimit = readLimit;
        }

        @Override
        public long size() {
            return data.limit();
        }

        @Override
        public int read(ByteBuffer destination, long position) {
            if (position >= size()) return -1;
            int offset = Math.toIntExact(position);
            int count = Math.min(Math.min(destination.remaining(), readLimit), data.limit() - offset);
            destination.put(data.slice(offset, count));
            bytesRead += count;
            reads++;
            return count;
        }

        @Override
        public int write(ByteBuffer source, long position) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void truncate(long size) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void force() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void seal() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() { }
    }
}
