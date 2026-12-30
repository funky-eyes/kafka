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

import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.SimpleRecord;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaRecordBatchAdapterTest {
    @Test
    void singleBatchOwnsItsBytesEvenAfterTheRequestIsReused() {
        var original = records(10L);
        var request = ByteBuffer.allocate(original.sizeInBytes()).put(original.buffer()).flip();
        var serialized = KafkaRecordBatchAdapter.serializeBatches(MemoryRecords.readableRecords(request));
        assertEquals(1, serialized.size());
        var batch = serialized.get(0);
        var owned = batch.toOwnedDataBatch();
        request.clear().put(new byte[request.capacity()]);

        assertEquals(original.buffer(), batch.bytes());
        assertEquals(original.buffer(), owned.bytes());
        assertTrue(batch.bytes().isReadOnly());
        assertTrue(owned.bytes().isReadOnly());
        batch.bytes().get();
        owned.bytes().get();
        assertEquals(original.sizeInBytes(), batch.sizeInBytes());
        assertEquals(original.buffer(), owned.bytes());
        assertThrows(UnsupportedOperationException.class, serialized::clear);
    }

    @Test
    void compressedBatchOwnsExactlyTheReadOnlyDirectSlice() {
        var records = MemoryRecords.withRecords(7L, Compression.gzip().build(), 3,
            new SimpleRecord(10L, new byte[] {1}), new SimpleRecord(11L, new byte[] {2}));
        var source = ByteBuffer.allocateDirect(records.sizeInBytes() + 17);
        source.position(9).put(records.buffer()).flip().position(9);
        var request = source.slice().asReadOnlyBuffer();
        var batch = KafkaRecordBatchAdapter.serializeBatches(MemoryRecords.readableRecords(request)).get(0);
        source.clear().put(new byte[source.capacity()]);
        assertEquals(0, request.position());
        assertEquals(records.buffer(), batch.bytes());
        assertEquals(7L, batch.firstOffset());
        assertEquals(8L, batch.lastOffset());
        assertEquals(3, batch.leaderEpoch());
        assertEquals(11L, batch.maxTimestamp());
    }

    @Test
    void legacyBatchRetainsItsOriginalWireBytes() {
        var records = MemoryRecords.withRecords(RecordBatch.MAGIC_VALUE_V1, 4L, Compression.NONE,
            new SimpleRecord(10L, new byte[] {1, 2}));
        var serialized = KafkaRecordBatchAdapter.serializeBatches(records);
        assertEquals(1, serialized.size());
        assertEquals(records.buffer(), serialized.get(0).bytes());
        assertEquals(4L, serialized.get(0).firstOffset());
    }

    @Test
    void emptyAndMultipleBatchesPreserveBoundariesAndOrder() {
        assertTrue(KafkaRecordBatchAdapter.serializeBatches(MemoryRecords.EMPTY).isEmpty());
        assertTrue(KafkaRecordBatchAdapter.toOwnedDataBatches(MemoryRecords.EMPTY).isEmpty());
        var first = records(8L);
        var next = records(10L);
        var last = records(12L);
        var combined = ByteBuffer.allocate(first.sizeInBytes() + next.sizeInBytes() + last.sizeInBytes());
        combined.put(first.buffer()).put(next.buffer()).put(last.buffer()).flip();
        var owned = KafkaRecordBatchAdapter.toOwnedDataBatches(MemoryRecords.readableRecords(combined));
        assertEquals(List.of(8L, 10L, 12L), owned.stream().map(batch -> batch.firstOffset()).toList());
        assertEquals(List.of(9L, 11L, 13L), owned.stream().map(batch -> batch.lastOffset()).toList());
        assertEquals(first.buffer(), owned.get(0).bytes());
        assertEquals(next.buffer(), owned.get(1).bytes());
        assertEquals(last.buffer(), owned.get(2).bytes());
        assertThrows(UnsupportedOperationException.class, owned::clear);
    }

    private static MemoryRecords records(long firstOffset) {
        return MemoryRecords.withRecords(firstOffset, Compression.NONE, 3,
            new SimpleRecord(10L, new byte[] {1, 2}), new SimpleRecord(11L, new byte[] {3}));
    }
}
