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
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.zip.CRC32C;

/** Experimental block framing for the opt-in parallel block WAL. */
final class AlignedWalBlockCodec {
    static final int MAGIC = 0x4b574233; // KWB3
    static final int HEADER_BYTES = 64;
    static final int CRC_OFFSET = 48;
    static final int MAX_BLOCK_BYTES = 256 * 1024 * 1024;
    static final int VERSION = 1;

    // Only the fixed ring writer pool borrows these buffers. Keep them separate from the
    // backend's I/O scratch space: a wrap marker may be written after encoding the block.
    private static final int WRITE_ALIGNMENT = 4096;
    // Leave room for a full 1 MiB of batches, another 64 KiB and a page of framing.
    // This limits retained memory only. Admission and the on-disk block size are independent.
    static final int MAX_REUSABLE_BLOCK_BYTES = 1024 * 1024 + 64 * 1024 + WRITE_ALIGNMENT;
    private static final byte[] ZERO_PADDING = new byte[WRITE_ALIGNMENT];
    private static final ThreadLocal<ByteBuffer> WRITE_BUFFER = ThreadLocal.withInitial(() ->
        ByteBuffer.allocateDirect(MAX_REUSABLE_BLOCK_BYTES + WRITE_ALIGNMENT - 1).alignedSlice(WRITE_ALIGNMENT));

    private AlignedWalBlockCodec() { }

    record Group(long id, List<WalRecord> records) {
        Group {
            if (id < 0 || records == null || records.isEmpty())
                throw new IllegalArgumentException("invalid group");
            records = List.copyOf(records);
            for (WalRecord record : records) {
                if (record.type() == WalRecordType.GROUP_COMMIT)
                    throw new IllegalArgumentException("group commit is internal");
            }
        }
    }

    record Entry(WalRecord record, long walOffset, int length) { }
    record DecodedGroup(long id, List<Entry> records) { }
    record DecodedBlock(int length, int checksum, List<DecodedGroup> groups) { }
    record EncodedBlock(ByteBuffer bytes, List<List<WalAppendResult>> groups, int encodedBytes) {
        // A difference within one alignment unit can leave the rounded length unchanged.
        void verifyEncodedBytes(long expected) {
            if (encodedBytes != expected)
                throw new IllegalStateException("Encoded WAL length differs from admission");
        }
    }

    static ByteBuffer encode(long offset, long incarnationHigh, long incarnationLow,
                             int alignment, List<Group> groups) {
        return encodeWithLocations(offset, incarnationHigh, incarnationLow, alignment, groups).bytes();
    }

    static EncodedBlock encodeWithLocations(long offset, long incarnationHigh, long incarnationLow,
                                            int alignment, List<Group> groups) {
        return encodeInto(offset, incarnationHigh, incarnationLow, alignment, groups, false);
    }

    /**
     * The writer must finish all positional writes before the next encode on this thread.
     * Only the locations, never the borrowed bytes, may escape to the completion path.
     */
    static EncodedBlock encodeForWrite(long offset, long incarnationHigh, long incarnationLow,
                                       int alignment, List<Group> groups) {
        return encodeInto(offset, incarnationHigh, incarnationLow, alignment, groups, true);
    }

    private static EncodedBlock encodeInto(long offset, long incarnationHigh, long incarnationLow,
                                           int alignment, List<Group> groups, boolean borrowBuffer) {
        checkAlignment(alignment);
        if (offset < 0 || offset % alignment != 0 || groups == null || groups.isEmpty())
            throw new IllegalArgumentException("invalid block offset or groups");
        long payload = 0;
        long previousId = -1;
        for (Group group : groups) {
            Objects.requireNonNull(group, "group");
            if (group.id() <= previousId) throw new IllegalArgumentException("non-increasing group id");
            previousId = group.id();
            for (WalRecord record : group.records()) {
                payload = Math.addExact(payload, WalRecordCodec.encodedLength(record));
            }
            payload = Math.addExact(payload, WalRecordCodec.HEADER_BYTES);
        }
        long unaligned = Math.addExact(HEADER_BYTES, payload);
        long rounded = Math.multiplyExact(Math.floorDiv(Math.addExact(unaligned, alignment - 1L), alignment), alignment);
        if (rounded > MAX_BLOCK_BYTES || offset > Long.MAX_VALUE - rounded)
            throw new IllegalArgumentException("block exceeds supported size or address range");
        int length = Math.toIntExact(rounded);
        boolean reuse = borrowBuffer && alignment == WRITE_ALIGNMENT && length <= MAX_REUSABLE_BLOCK_BYTES;
        ByteBuffer output = reuse ? WRITE_BUFFER.get().slice(0, length) : ByteBuffer.allocate(length);
        output.order(ByteOrder.BIG_ENDIAN);
        output.putInt(MAGIC).putInt(VERSION).putInt(length).putInt(Math.toIntExact(payload));
        output.putLong(offset).putLong(incarnationHigh).putLong(incarnationLow);
        output.putInt(groups.size()).putInt(0).putInt(0).putInt(0).putLong(0L);
        List<List<WalAppendResult>> locations = new ArrayList<>(groups.size());
        for (Group group : groups) {
            List<WalAppendResult> groupLocations = new ArrayList<>(group.records().size());
            for (WalRecord record : group.records()) {
                long recordOffset = Math.addExact(offset, output.position());
                int recordLength = WalRecordCodec.writeTo(output, record);
                groupLocations.add(new WalAppendResult(recordOffset, recordLength));
            }
            WalRecordCodec.writeTo(output, WalRecord.groupCommit(group.id(), group.records().size()));
            locations.add(List.copyOf(groupLocations));
        }
        int encodedBytes = output.position();
        if (encodedBytes != unaligned) throw new IllegalStateException("WAL block size differs from encoded records");
        // The checksum covers the aligned tail, including all padding bytes.
        if (reuse) output.put(ZERO_PADDING, 0, output.remaining());
        output.putInt(CRC_OFFSET, checksum(output));
        output.position(0).limit(length);
        return new EncodedBlock(output.asReadOnlyBuffer(), List.copyOf(locations), encodedBytes);
    }

    static DecodedBlock decode(ByteBuffer bytes, long expectedOffset, long incarnationHigh,
                               long incarnationLow, int alignment) throws IOException {
        return decode(bytes, expectedOffset, incarnationHigh, incarnationLow, alignment, false);
    }

    /** The decoded records borrow the block and are confined to the built-in remote reclaim check. */
    static DecodedBlock decodeForRemoteReclaim(ByteBuffer bytes, long expectedOffset, long incarnationHigh,
                                               long incarnationLow, int alignment) throws IOException {
        return decode(bytes, expectedOffset, incarnationHigh, incarnationLow, alignment, true);
    }

    /** Borrow only while selecting records; selected DATA payloads must be copied before returning. */
    static DecodedBlock decodeForReadSelection(ByteBuffer bytes, long expectedOffset, long incarnationHigh,
                                               long incarnationLow, int alignment) throws IOException {
        return decode(bytes, expectedOffset, incarnationHigh, incarnationLow, alignment, true);
    }

    private static DecodedBlock decode(ByteBuffer bytes, long expectedOffset, long incarnationHigh,
                                       long incarnationLow, int alignment, boolean borrowBodies) throws IOException {
        checkAlignment(alignment);
        Objects.requireNonNull(bytes, "bytes");
        ByteBuffer block = bytes.slice().order(ByteOrder.BIG_ENDIAN);
        if (block.remaining() < HEADER_BYTES) throw corrupt("truncated block header");
        int length = block.getInt(8);
        int payloadLength = block.getInt(12);
        int groupCount = block.getInt(40);
        validateHeader(block, expectedOffset, incarnationHigh, incarnationLow, alignment);
        int payloadEnd = HEADER_BYTES + payloadLength;
        for (int i = payloadEnd; i < length; i++) if (block.get(i) != 0) throw corrupt("nonzero padding");
        ByteBuffer payload = block.duplicate();
        payload.position(HEADER_BYTES).limit(payloadEnd);
        ByteBuffer recordBytes = payload.slice();
        MemoryHandle handle = new MemoryHandle(recordBytes);
        List<DecodedGroup> groups = new ArrayList<>();
        List<Entry> pending = new ArrayList<>();
        long cursor = 0, previousGroupId = -1;
        while (cursor < payloadLength) {
            WalRecordCodec.ReadResult result = readRecord(handle, recordBytes, cursor, borrowBodies);
            if (result.status() != WalRecordCodec.ReadStatus.COMPLETE || result.length() <= 0)
                throw corrupt("incomplete record in block");
            WalRecord record = result.record();
            if (record.type() == WalRecordType.GROUP_COMMIT) {
                if (record.groupRecordCount() != pending.size() || record.groupId() <= previousGroupId)
                    throw corrupt("invalid group commit");
                previousGroupId = record.groupId();
                groups.add(new DecodedGroup(record.groupId(), List.copyOf(pending)));
                pending.clear();
            } else {
                pending.add(new Entry(record, Math.addExact(expectedOffset, HEADER_BYTES + cursor), result.length()));
            }
            cursor = Math.addExact(cursor, result.length());
        }
        if (!pending.isEmpty() || groups.size() != groupCount) throw corrupt("incomplete or missing group");
        return new DecodedBlock(length, block.getInt(CRC_OFFSET), List.copyOf(groups));
    }

    private static WalRecordCodec.ReadResult readRecord(MemoryHandle handle, ByteBuffer recordBytes, long cursor,
                                                        boolean borrowBodies) throws IOException {
        return borrowBodies
            ? WalRecordCodec.readBorrowed(recordBytes, Math.toIntExact(cursor))
            : WalRecordCodec.read(handle, cursor);
    }

    private static void validateHeader(ByteBuffer block, long expectedOffset, long high, long low,
                                       int alignment) throws WalCorruptionException {
        validateShape(block, expectedOffset, alignment);
        validateIdentity(block, expectedOffset, high, low);
    }

    private static void validateShape(ByteBuffer block, long expectedOffset, int alignment) throws WalCorruptionException {
        int length = block.getInt(8);
        int payload = block.getInt(12);
        if (block.getInt(0) != MAGIC || block.getInt(4) != VERSION || length < HEADER_BYTES ||
            length > MAX_BLOCK_BYTES) throw corrupt("invalid block magic, version or size");
        if (length % alignment != 0 || length != block.remaining() || expectedOffset < 0 ||
            expectedOffset % alignment != 0 || expectedOffset > Long.MAX_VALUE - length)
            throw corrupt("invalid block length or offset");
        if (payload <= 0 || payload > length - HEADER_BYTES || block.getInt(40) <= 0)
            throw corrupt("invalid block payload or group count");
    }

    private static void validateIdentity(ByteBuffer block, long expectedOffset, long high,
                                         long low) throws WalCorruptionException {
        if (block.getLong(16) != expectedOffset || block.getLong(24) != high || block.getLong(32) != low)
            throw corrupt("invalid block identity");
        if (block.getInt(44) != 0 || block.getInt(52) != 0 || block.getLong(56) != 0 ||
            checksum(block) != block.getInt(CRC_OFFSET)) throw corrupt("invalid block flags or checksum");
    }

    private static void checkAlignment(int alignment) {
        if (alignment < HEADER_BYTES || (alignment & (alignment - 1)) != 0)
            throw new IllegalArgumentException("alignment must be a power of two at least " + HEADER_BYTES);
    }

    private static int checksum(ByteBuffer bytes) {
        ByteBuffer view = bytes.duplicate();
        view.position(0).limit(bytes.limit());
        CRC32C crc = new CRC32C();
        view.limit(CRC_OFFSET);
        crc.update(view);
        view.limit(bytes.limit()).position(CRC_OFFSET + Integer.BYTES);
        crc.update(view);
        return (int) crc.getValue();
    }

    private static WalCorruptionException corrupt(String message) {
        return new WalCorruptionException(message);
    }

    private static final class MemoryHandle implements WalIoBackend.Handle {
        private final ByteBuffer data;
        MemoryHandle(ByteBuffer data) {
            this.data = data.asReadOnlyBuffer();
        }
        public long size() {
            return data.limit();
        }
        public int read(ByteBuffer dst, long position) {
            if (position < 0 || position >= data.limit()) return -1;
            ByteBuffer source = data.duplicate();
            source.position((int) position).limit(Math.min(data.limit(), (int) position + dst.remaining()));
            int n = source.remaining();
            dst.put(source);
            return n;
        }
        public int write(ByteBuffer src, long position) {
            throw new UnsupportedOperationException();
        }
        public void truncate(long size) {
            throw new UnsupportedOperationException();
        }
        public void force() {
            throw new UnsupportedOperationException();
        }
        public void seal() {
            throw new UnsupportedOperationException();
        }
        public void close() { }
    }
}
