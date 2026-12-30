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

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AlignedWalBlockCodecTest {
    private static final int ALIGNMENT = 4096;

    @Test
    void reusableWritesPreserveWireFormat() throws Exception {
        // A shorter block follows a non-zero one on the same worker. Both its header
        // and the entire CRC-covered tail must be independent of the previous payload.
        int overhead = AlignedWalBlockCodec.HEADER_BYTES + 2 * WalRecordCodec.HEADER_BYTES;
        int exact = ALIGNMENT - overhead;
        for (int size : new int[] {1024 * 1024 - overhead, 1, exact, exact + 1, 17}) {
            byte[] bytes = new byte[size + 4];
            Arrays.fill(bytes, (byte) 0x5a);
            ByteBuffer payload = ByteBuffer.wrap(bytes, 2, size);
            var record = WalRecord.dataOwned(1, 2, 0, 3, 8, 9, payload);
            payload.clear();
            assertEquals(size, record.payloadSize());
            var groups = List.of(new AlignedWalBlockCodec.Group(7, List.of(record)));
            var expected = AlignedWalBlockCodec.encodeWithLocations(ALIGNMENT, 3, 4, ALIGNMENT, groups);
            var actual = AlignedWalBlockCodec.encodeForWrite(ALIGNMENT, 3, 4, ALIGNMENT, groups);
            assertTrue(actual.bytes().isDirect());
            assertTrue(actual.bytes().isReadOnly());
            assertEquals(0, actual.bytes().alignmentOffset(0, ALIGNMENT));
            assertEquals(overhead + size, expected.encodedBytes());
            assertEquals(expected.encodedBytes(), actual.encodedBytes());
            assertEquals(expected.bytes(), actual.bytes());
            assertEquals(expected.groups(), actual.groups());
            var decoded = AlignedWalBlockCodec.decode(actual.bytes(), ALIGNMENT, 3, 4, ALIGNMENT);
            assertEquals(record.payload(), decoded.groups().get(0).records().get(0).record().payload());
        }
    }

    @Test
    void paddingCannotHideAOneByteAdmissionMismatch() {
        var groups = List.of(new AlignedWalBlockCodec.Group(1, List.of(WalRecord.truncate(1, 2, 0, 1, 0))));
        var block = AlignedWalBlockCodec.encodeWithLocations(0, 3, 4, ALIGNMENT, groups);
        int size = AlignedWalBlockCodec.HEADER_BYTES + 2 * WalRecordCodec.HEADER_BYTES;
        assertEquals(ALIGNMENT, block.bytes().remaining());
        block.verifyEncodedBytes(size);
        assertThrows(IllegalStateException.class, () -> block.verifyEncodedBytes(size - 1));
        assertThrows(IllegalStateException.class, () -> block.verifyEncodedBytes(size + 1));
    }

    @Test
    void reusableWritesCoverFramingAcrossTheOneMiBBoundary() throws Exception {
        int overhead = AlignedWalBlockCodec.HEADER_BYTES + 2 * WalRecordCodec.HEADER_BYTES;
        int limit = (1024 + 68) * 1024;
        for (int size : new int[] {limit - overhead, 1024 * 1024, 1024 * 1024 - overhead + 1}) {
            byte[] data = new byte[size];
            Arrays.fill(data, (byte) 0x53);
            var groups = List.of(new AlignedWalBlockCodec.Group(1, List.of(
                WalRecord.data(1, 2, 0, 0, 0, 0, data))));
            var encoded = AlignedWalBlockCodec.encodeForWrite(0, 3, 4, ALIGNMENT, groups);
            assertTrue(encoded.bytes().isDirect());
            assertEquals(0, encoded.bytes().alignmentOffset(0, ALIGNMENT));
            assertEquals(AlignedWalBlockCodec.encode(0, 3, 4, ALIGNMENT, groups), encoded.bytes());
            var decoded = AlignedWalBlockCodec.decode(encoded.bytes(), 0, 3, 4, ALIGNMENT);
            assertEquals(ByteBuffer.wrap(data), decoded.groups().get(0).records().get(0).record().payload());
        }
    }

    @Test
    void oversizedBlocksFallBackToOwnedStorage() {
        int overhead = AlignedWalBlockCodec.HEADER_BYTES + 2 * WalRecordCodec.HEADER_BYTES;
        int payload = (1024 + 68) * 1024 - overhead + 1;
        var large = List.of(new AlignedWalBlockCodec.Group(1, List.of(
            WalRecord.data(1, 2, 0, 0, 0, 0, new byte[payload]))));
        var encoded = AlignedWalBlockCodec.encodeForWrite(0, 3, 4, ALIGNMENT, large);
        assertFalse(encoded.bytes().isDirect());
        assertEquals(AlignedWalBlockCodec.encode(0, 3, 4, ALIGNMENT, large), encoded.bytes());

        var small = List.of(new AlignedWalBlockCodec.Group(2, List.of(WalRecord.truncate(1, 2, 0, 1, 0))));
        var otherAlignment = AlignedWalBlockCodec.encodeForWrite(0, 3, 4, 8192, small);
        assertFalse(otherAlignment.bytes().isDirect());
        assertEquals(AlignedWalBlockCodec.encode(0, 3, 4, 8192, small), otherAlignment.bytes());
    }
}
