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
import org.apache.kafka.common.record.internal.AbstractRecords;
import org.apache.kafka.common.record.internal.DefaultRecordsSend;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.Records;
import org.apache.kafka.common.utils.AbstractIterator;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** A Fetch response over immutable, complete batch buffers. */
final class SharedFetchRecords extends AbstractRecords {
    private final List<ByteBuffer> buffers;
    private final int size;

    SharedFetchRecords(List<ByteBuffer> buffers, int size) {
        this.buffers = buffers.stream().map(buffer -> buffer.slice().asReadOnlyBuffer()).toList();
        this.size = size;
    }

    @Override
    public int sizeInBytes() {
        return size;
    }

    @Override
    public Iterable<? extends RecordBatch> batches() {
        return this::batchIterator;
    }

    @Override
    public AbstractIterator<RecordBatch> batchIterator() {
        return new AbstractIterator<>() {
            private int index;
            private AbstractIterator<? extends RecordBatch> current = MemoryRecords.EMPTY.batchIterator();

            @Override
            protected RecordBatch makeNext() {
                while (!current.hasNext() && index < buffers.size()) {
                    current = MemoryRecords.readableRecords(buffers.get(index++).duplicate()).batchIterator();
                }
                return current.hasNext() ? current.next() : allDone();
            }
        };
    }

    @Override
    public DefaultRecordsSend<Records> toSend() {
        return new DefaultRecordsSend<>(this) {
            private final ByteBuffer[] pending = buffers.stream().map(ByteBuffer::duplicate).toArray(ByteBuffer[]::new);
            private int next;

            @Override
            protected int writeTo(TransferableChannel channel, int previouslyWritten, int remaining) throws IOException {
                int written = Math.toIntExact(channel.write(pending, next, pending.length - next));
                while (next < pending.length && !pending[next].hasRemaining()) next++;
                return written;
            }
        };
    }

    @Override
    public int writeTo(TransferableChannel channel, int position, int length) throws IOException {
        Objects.checkFromIndexSize(position, length, size);
        if (length == 0) return 0;
        return Math.toIntExact(channel.write(range(position, length).toArray(ByteBuffer[]::new)));
    }

    @Override
    public Records slice(int position, int length) {
        Objects.checkFromIndexSize(position, 0, size);
        if (length < 0) throw new IllegalArgumentException("Negative slice length");
        int count = Math.min(length, size - position);
        return count == 0 ? MemoryRecords.EMPTY : new SharedFetchRecords(range(position, count), count);
    }

    MemoryRecords materialize() {
        ByteBuffer data = ByteBuffer.allocate(size);
        for (ByteBuffer buffer : buffers) data.put(buffer.duplicate());
        return MemoryRecords.readableRecords(data.flip());
    }

    private List<ByteBuffer> range(int position, int length) {
        List<ByteBuffer> selected = new ArrayList<>();
        int skip = position;
        int remaining = length;
        for (ByteBuffer buffer : buffers) {
            int bytes = buffer.remaining();
            if (skip >= bytes) {
                skip -= bytes;
            } else {
                int take = Math.min(remaining, bytes - skip);
                selected.add(buffer.slice(skip, take));
                remaining -= take;
                if (remaining == 0) break;
                skip = 0;
            }
        }
        return selected;
    }
}
