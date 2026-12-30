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

import com.sun.nio.file.ExtendedOpenOption;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashSet;
import java.util.Set;

/** Portable reference {@link WalIoBackend} backed by {@link FileChannel}. */
public final class FileChannelWalIoBackend implements WalIoBackend {
    private static final int PREALLOCATION_CHUNK_BYTES = 1024 * 1024;
    private static final int DIRECT_IO_ALIGNMENT = 4096;
    private static final ByteBuffer ZERO_CHUNK = ByteBuffer.allocate(PREALLOCATION_CHUNK_BYTES).asReadOnlyBuffer();
    private static final ThreadLocal<ByteBuffer> DIRECT_BUFFER = ThreadLocal.withInitial(() ->
        ByteBuffer.allocateDirect(PREALLOCATION_CHUNK_BYTES + DIRECT_IO_ALIGNMENT - 1).alignedSlice(DIRECT_IO_ALIGNMENT));
    private final boolean direct;

    public FileChannelWalIoBackend() {
        this(false);
    }

    private FileChannelWalIoBackend(boolean direct) {
        this.direct = direct;
    }

    /** On Linux, use direct I/O for a WAL with 4 KiB-aligned offsets and transfer sizes. */
    public static FileChannelWalIoBackend direct() {
        return new FileChannelWalIoBackend(true);
    }

    @Override
    public Handle openRead(Path path) throws IOException {
        return new FileChannelHandle(path, openChannel(path, StandardOpenOption.READ), false);
    }

    @Override
    public Handle reopen(Path path) throws IOException {
        return new FileChannelHandle(
            path,
            openChannel(path, StandardOpenOption.READ, StandardOpenOption.WRITE),
            false
        );
    }

    @Override
    public Handle create(Path path) throws IOException {
        return new FileChannelHandle(
            path,
            openChannel(
                path,
                StandardOpenOption.CREATE_NEW,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
            ),
            true
        );
    }

    @Override
    public long size(Path path) throws IOException {
        return Files.size(path);
    }

    @Override
    public boolean supportsPreallocation() {
        return true;
    }

    @Override
    public boolean supportsDirectIo() {
        return direct;
    }

    private FileChannel openChannel(Path path, StandardOpenOption... options) throws IOException {
        if (!direct) {
            return FileChannel.open(path, options);
        }
        if (!"Linux".equals(System.getProperty("os.name"))) {
            throw new IOException("The direct WAL I/O backend requires Linux");
        }
        Set<OpenOption> directOptions = new HashSet<>(Set.of(options));
        Path fileStorePath = directOptions.contains(StandardOpenOption.CREATE_NEW) ? path.toAbsolutePath().getParent() : path;
        long blockSize = Files.getFileStore(fileStorePath).getBlockSize();
        if (blockSize <= 0 || DIRECT_IO_ALIGNMENT % blockSize != 0) {
            throw new IOException("Direct WAL I/O requires a filesystem block size compatible with 4 KiB: " + path +
                " has block size " + blockSize);
        }
        directOptions.add(ExtendedOpenOption.DIRECT);
        try {
            return FileChannel.open(path, directOptions);
        } catch (UnsupportedOperationException e) {
            throw new IOException("Direct WAL I/O is unsupported for " + path, e);
        }
    }

    private final class FileChannelHandle implements Handle {
        private final Path path;
        private final FileChannel channel;
        private boolean directoryEntryDirty;

        private FileChannelHandle(Path path, FileChannel channel, boolean directoryEntryDirty) {
            this.path = path;
            this.channel = channel;
            this.directoryEntryDirty = directoryEntryDirty;
        }

        @Override
        public long size() throws IOException {
            return channel.size();
        }

        @Override
        public int read(ByteBuffer destination, long position) throws IOException {
            if (!direct) return channel.read(destination, position);
            if (destination.isReadOnly()) throw new IllegalArgumentException("Read-only destination");
            if (!destination.hasRemaining()) return 0;
            if (canTransferDirectly(destination)) {
                return transferAligned(destination, position, false);
            }
            ByteBuffer aligned = alignedBuffer(destination.remaining(), position);
            int read = channel.read(aligned, position);
            if (read > 0) destination.put(aligned.flip());
            return read;
        }

        @Override
        public int preferredReadAlignment() {
            return preferredWriteAlignment();
        }

        @Override
        public int preferredWriteAlignment() {
            return direct ? DIRECT_IO_ALIGNMENT : 0;
        }

        @Override
        public int write(ByteBuffer source, long position) throws IOException {
            if (!direct) return channel.write(source, position);
            if (!source.hasRemaining()) return 0;
            if (canTransferDirectly(source)) {
                return transferAligned(source, position, true);
            }
            ByteBuffer aligned = alignedBuffer(source.remaining(), position);
            ByteBuffer copy = source.duplicate();
            copy.limit(copy.position() + aligned.remaining());
            aligned.put(copy).flip();
            int written = channel.write(aligned, position);
            if (written > 0) source.position(source.position() + written);
            return written;
        }

        private boolean canTransferDirectly(ByteBuffer buffer) {
            return buffer.isDirect() && buffer.alignmentOffset(buffer.position(), DIRECT_IO_ALIGNMENT) == 0;
        }

        private int transferAligned(ByteBuffer buffer, long position, boolean write) throws IOException {
            // Check the entire request before exposing its first chunk. Let FileChannel advance the
            // original position by the actual transfer, including short I/O, without a staging copy.
            checkAlignment(buffer.remaining(), position);
            if (buffer.remaining() <= PREALLOCATION_CHUNK_BYTES)
                return write ? channel.write(buffer, position) : channel.read(buffer, position);
            int limit = buffer.limit();
            try {
                buffer.limit(buffer.position() + PREALLOCATION_CHUNK_BYTES);
                return write ? channel.write(buffer, position) : channel.read(buffer, position);
            } finally {
                buffer.limit(limit);
            }
        }

        private ByteBuffer alignedBuffer(int bytes, long position) throws IOException {
            checkAlignment(bytes, position);
            ByteBuffer buffer = DIRECT_BUFFER.get();
            buffer.clear().limit(Math.min(bytes, PREALLOCATION_CHUNK_BYTES));
            return buffer;
        }

        private void checkAlignment(int bytes, long position) throws IOException {
            if (position < 0 || position % DIRECT_IO_ALIGNMENT != 0 || bytes % DIRECT_IO_ALIGNMENT != 0) {
                throw new IOException("Direct WAL I/O requires aligned position and length: " + position + ", " + bytes);
            }
        }

        @Override
        public void truncate(long size) throws IOException {
            channel.truncate(size);
        }

        @Override
        public void preallocate(long size) throws IOException {
            if (size <= 0) {
                throw new IllegalArgumentException("preallocation size must be positive");
            }
            long currentSize = channel.size();
            if (currentSize != 0L) {
                throw new IOException(
                    "WAL preallocation requires a newly-created empty file: path=" + path + ", size=" + currentSize);
            }

            long position = 0L;
            while (position < size) {
                int chunkBytes = (int) Math.min(PREALLOCATION_CHUNK_BYTES, size - position);
                ByteBuffer zeroes = ZERO_CHUNK.duplicate();
                zeroes.limit(chunkBytes);
                while (zeroes.hasRemaining()) {
                    int written = write(zeroes, position);
                    if (written <= 0) {
                        throw new IOException("Unable to make progress preallocating WAL at position " + position);
                    }
                    position = Math.addExact(position, written);
                }
            }
            if (channel.size() != size) {
                throw new IOException(
                    "WAL preallocation established unexpected size: expected=" + size + ", actual=" + channel.size());
            }
        }

        @Override
        public void force() throws IOException {
            channel.force(false);
            if (directoryEntryDirty) {
                Path parent = path.toAbsolutePath().normalize().getParent();
                if (parent != null) {
                    Utils.flushDir(parent);
                }
                directoryEntryDirty = false;
            }
        }

        @Override
        public void seal() throws IOException {
            IOException error = null;
            try {
                force();
            } catch (IOException e) {
                error = e;
            }
            try {
                close();
            } catch (IOException e) {
                if (error == null) {
                    error = e;
                } else {
                    error.addSuppressed(e);
                }
            }
            if (error != null) {
                throw error;
            }
        }

        @Override
        public void close() throws IOException {
            channel.close();
        }
    }
}
