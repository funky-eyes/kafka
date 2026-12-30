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

import org.apache.kafka.common.record.internal.DefaultRecordBatch;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MutableRecordBatch;
import org.apache.kafka.common.utils.ByteBufferOutputStream;
import org.apache.kafka.storage.internals.shared.SharedStorageEngine;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * Version-specific Kafka adapter kept outside the shared-storage engine.
 *
 * <p>Remote identity is defined at Kafka RecordBatch boundaries. This adapter materializes each mutable Kafka batch
 * into one owned buffer using Kafka's stable batch serialization API. The engine therefore never depends on
 * MemoryRecords' private backing-buffer layout.</p>
 */
public final class KafkaRecordBatchAdapter {
    private KafkaRecordBatchAdapter() {
    }

    public static List<SerializedBatch> serializeBatches(MemoryRecords records) {
        var batches = records.batches().iterator();
        if (!batches.hasNext()) return List.of();
        SerializedBatch first = serializeBatch(batches.next());
        if (!batches.hasNext()) return List.of(first);

        List<SerializedBatch> result = new ArrayList<>();
        result.add(first);
        do {
            result.add(serializeBatch(batches.next()));
        } while (batches.hasNext());
        return List.copyOf(result);
    }

    private static SerializedBatch serializeBatch(MutableRecordBatch batch) {
        // The request buffer may be reused immediately after admission, before the WAL write.
        int size = batch.sizeInBytes();
        ByteBuffer serialized = ByteBuffer.allocate(size);
        if (batch instanceof DefaultRecordBatch current) {
            current.writeTo(serialized);
        } else {
            ByteBufferOutputStream output = new ByteBufferOutputStream(serialized);
            batch.writeTo(output);
            serialized = output.buffer();
        }
        serialized.flip();
        if (serialized.remaining() != size) {
            throw new IllegalStateException(
                "Serialized Kafka batch size mismatch: expected=" + size + ", actual=" + serialized.remaining());
        }
        return new SerializedBatch(batch.baseOffset(), batch.lastOffset(), batch.partitionLeaderEpoch(),
            batch.maxTimestamp(), serialized);
    }

    /**
     * Converts one Kafka MemoryRecords append into the exact atomic group consumed by SharedStorageEngine.
     * Each returned ByteBuffer is exclusively owned by the resulting batch group.
     */
    public static List<SharedStorageEngine.OwnedDataBatch> toOwnedDataBatches(MemoryRecords records) {
        List<SerializedBatch> serialized = serializeBatches(records);
        if (serialized.isEmpty()) return List.of();
        if (serialized.size() == 1) return List.of(serialized.get(0).toOwnedDataBatch());
        List<SharedStorageEngine.OwnedDataBatch> result = new ArrayList<>(serialized.size());
        for (SerializedBatch batch : serialized) {
            result.add(batch.toOwnedDataBatch());
        }
        return List.copyOf(result);
    }

    public static final class SerializedBatch {
        private final long firstOffset;
        private final long lastOffset;
        private final int leaderEpoch;
        private final long maxTimestamp;
        private final ByteBuffer ownedBytes;

        public SerializedBatch(long firstOffset, long lastOffset, int leaderEpoch, long maxTimestamp, ByteBuffer bytes) {
            if (firstOffset < 0 || lastOffset < firstOffset) {
                throw new IllegalArgumentException("invalid Kafka batch offset range");
            }
            if (bytes == null || !bytes.hasRemaining()) {
                throw new IllegalArgumentException("serialized Kafka batch must not be empty");
            }
            this.firstOffset = firstOffset;
            this.lastOffset = lastOffset;
            this.leaderEpoch = leaderEpoch;
            this.maxTimestamp = maxTimestamp;
            this.ownedBytes = bytes.duplicate();
        }

        public long firstOffset() {
            return firstOffset;
        }

        public long lastOffset() {
            return lastOffset;
        }

        public int leaderEpoch() {
            return leaderEpoch;
        }

        public long maxTimestamp() {
            return maxTimestamp;
        }

        int sizeInBytes() {
            return ownedBytes.remaining();
        }

        public ByteBuffer bytes() {
            return ownedBytes.asReadOnlyBuffer();
        }

        SharedStorageEngine.OwnedDataBatch toOwnedDataBatch() {
            // OwnedDataBatch captures its own read-only view.
            return new SharedStorageEngine.OwnedDataBatch(leaderEpoch, firstOffset, lastOffset, ownedBytes);
        }
    }
}
