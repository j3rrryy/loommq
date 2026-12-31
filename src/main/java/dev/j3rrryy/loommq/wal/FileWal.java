package dev.j3rrryy.loommq.wal;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.zip.CRC32C;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public final class FileWal implements Wal {

    private static final int HEADER_SIZE = Integer.BYTES * 2;
    private static final int MAX_RECORD_SIZE = 10 * 1024 * 1024;
    private static final int CHUNK_SIZE = 64 * 1024 * 1024;
    private static final long FLUSH_INTERVAL_NANOS = 10_000_000L;

    private final FileChannel channel;
    private final Counter appends;
    private final Counter appendFailures;
    private final ReentrantLock writeLock = new ReentrantLock();
    private final Object mapLock = new Object();
    private final ConcurrentHashMap<Integer, MappedByteBuffer> windows = new ConcurrentHashMap<>();
    private final CRC32C crc32c = new CRC32C();
    private final byte[] scratch = new byte[Integer.BYTES];
    private final Thread flusher;
    private volatile long nextOffset;
    private volatile long writePosition;
    private volatile long[] positions = new long[16];
    private long lastForcedPosition;
    private volatile boolean closed;

    public FileWal(Path path, MeterRegistry registry) {
        this.appends = Counter.builder("loommq.wal.appends").register(registry);
        this.appendFailures = Counter.builder("loommq.wal.append.failures").register(registry);
        try {
            Path parent = path.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            boolean exists = Files.exists(path);
            this.channel = FileChannel.open(path, StandardOpenOption.CREATE,
                    StandardOpenOption.READ, StandardOpenOption.WRITE);
            if (exists) {
                recover();
            }
            log.info("WAL initialized at {}, next offset: {}", path, nextOffset);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to open WAL: " + path, e);
        }
        Gauge.builder("loommq.wal.size.bytes", this, FileWal::logicalSize).register(registry);
        this.flusher = Thread.ofVirtual().name("loommq-wal-flusher").start(this::flushLoop);
    }

    private double logicalSize() {
        return writePosition;
    }

    @Override
    public void append(byte[] payload) {
        if (payload.length > MAX_RECORD_SIZE) {
            throw new IllegalArgumentException("Record too large: " + payload.length);
        }
        writeLock.lock();
        try {
            if (closed) {
                throw new ClosedChannelException();
            }
            int length = payload.length;
            int recordSize = HEADER_SIZE + length;
            long start = writePosition;
            encodeInt(length);
            crc32c.reset();
            crc32c.update(scratch, 0, Integer.BYTES);
            crc32c.update(payload, 0, length);
            int checksum = (int) crc32c.getValue();
            putBytes(start, scratch);
            encodeInt(checksum);
            putBytes(start + Integer.BYTES, scratch);
            putBytes(start + HEADER_SIZE, payload);
            long offset = nextOffset;
            ensurePositionsCapacity(offset + 1);
            positions[(int) offset] = start;
            writePosition = start + recordSize;
            nextOffset = offset + 1;
            appends.increment();
        } catch (IOException e) {
            appendFailures.increment();
            throw new UncheckedIOException("Failed to append to WAL", e);
        } finally {
            writeLock.unlock();
        }
    }

    @Override
    public byte[] read(long offset) {
        if (offset < 0 || offset >= nextOffset) {
            return null;
        }
        long position = positions[(int) offset];
        try {
            int length = getInt(position);
            if (length < 0 || length > MAX_RECORD_SIZE) {
                throw new IOException("Invalid record length: " + length);
            }
            byte[] payload = new byte[length];
            getBytes(position + HEADER_SIZE, payload);
            return payload;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read from WAL", e);
        }
    }

    @Override
    public long nextOffset() {
        return nextOffset;
    }

    @Override
    public void replay(Consumer<byte[]> consumer) {
        long limit = nextOffset;
        for (long offset = 0; offset < limit; offset++) {
            byte[] data = read(offset);
            if (data == null) {
                return;
            }
            consumer.accept(data);
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        writeLock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            flusher.interrupt();
            forceWindows(lastForcedPosition, writePosition);
            lastForcedPosition = writePosition;
            windows.clear();
            try {
                var _ = channel.truncate(writePosition);
                channel.close();
            } catch (IOException e) {
                log.warn("Failed to close WAL channel", e);
            }
        } finally {
            writeLock.unlock();
        }
    }

    private void flushLoop() {
        while (!closed) {
            LockSupport.parkNanos(FLUSH_INTERVAL_NANOS);
            if (closed) {
                return;
            }
            forceDirtyWindows();
        }
    }

    private void forceDirtyWindows() {
        writeLock.lock();
        try {
            if (closed || writePosition <= lastForcedPosition) {
                return;
            }
            long to = writePosition;
            forceWindows(lastForcedPosition, to);
            lastForcedPosition = to;
        } catch (RuntimeException e) {
            log.warn("Failed to force WAL", e);
        } finally {
            writeLock.unlock();
        }
    }

    private void forceWindows(long from, long to) {
        if (to <= from) {
            return;
        }
        int first = (int) (from / CHUNK_SIZE);
        int last = (int) ((to - 1) / CHUNK_SIZE);
        for (int index = first; index <= last; index++) {
            MappedByteBuffer buffer = windows.get(index);
            if (buffer == null) {
                continue;
            }
            long windowStart = (long) index * CHUNK_SIZE;
            int start = (int) Math.max(0, from - windowStart);
            int end = (int) Math.min(CHUNK_SIZE, to - windowStart);
            if (end > start) {
                var _ = buffer.force(start, end - start);
            }
        }
    }

    private void encodeInt(int value) {
        scratch[0] = (byte) (value >>> 24);
        scratch[1] = (byte) (value >>> 16);
        scratch[2] = (byte) (value >>> 8);
        scratch[3] = (byte) value;
    }

    private int getInt(long position) throws IOException {
        byte[] bytes = new byte[Integer.BYTES];
        getBytes(position, bytes);
        return ((bytes[0] & 0xFF) << 24)
                | ((bytes[1] & 0xFF) << 16)
                | ((bytes[2] & 0xFF) << 8)
                | (bytes[3] & 0xFF);
    }

    private void putBytes(long position, byte[] src) throws IOException {
        int remaining = src.length;
        int srcOffset = 0;
        long current = position;
        while (remaining > 0) {
            int index = (int) (current / CHUNK_SIZE);
            int offset = (int) (current % CHUNK_SIZE);
            int len = Math.min(remaining, CHUNK_SIZE - offset);
            MappedByteBuffer buffer = window(index);
            var _ = buffer.put(offset, src, srcOffset, len);
            current += len;
            srcOffset += len;
            remaining -= len;
        }
    }

    private void getBytes(long position, byte[] dst) throws IOException {
        int remaining = dst.length;
        int dstOffset = 0;
        long current = position;
        while (remaining > 0) {
            int index = (int) (current / CHUNK_SIZE);
            int offset = (int) (current % CHUNK_SIZE);
            int len = Math.min(remaining, CHUNK_SIZE - offset);
            MappedByteBuffer buffer = window(index);
            var _ = buffer.get(offset, dst, dstOffset, len);
            current += len;
            dstOffset += len;
            remaining -= len;
        }
    }

    private MappedByteBuffer window(int index) throws IOException {
        MappedByteBuffer existing = windows.get(index);
        if (existing != null) {
            return existing;
        }
        synchronized (mapLock) {
            existing = windows.get(index);
            if (existing != null) {
                return existing;
            }
            long offset = (long) index * CHUNK_SIZE;
            MappedByteBuffer mapped = channel.map(FileChannel.MapMode.READ_WRITE, offset, CHUNK_SIZE);
            windows.put(index, mapped);
            return mapped;
        }
    }

    private void ensurePositionsCapacity(long required) throws IOException {
        if (required > Integer.MAX_VALUE) {
            throw new IOException("Too many WAL records");
        }
        long[] current = positions;
        if (required <= current.length) {
            return;
        }
        int newSize = current.length;
        while (newSize < required) {
            if (newSize > Integer.MAX_VALUE / 2) {
                newSize = Integer.MAX_VALUE;
                break;
            }
            newSize *= 2;
        }
        long[] updated = new long[newSize];
        System.arraycopy(current, 0, updated, 0, current.length);
        positions = updated;
    }

    private void recover() throws IOException {
        long currentPosition = 0;
        long fileSize = channel.size();
        ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);
        byte[] lengthBytes = new byte[Integer.BYTES];
        long offset = 0;
        while (currentPosition + HEADER_SIZE <= fileSize) {
            header.clear();
            readFully(header, currentPosition);
            header.flip();
            int length = header.getInt();
            int expectedChecksum = header.getInt();
            if (length <= 0 || length > MAX_RECORD_SIZE
                    || currentPosition + HEADER_SIZE + length > fileSize) {
                break;
            }
            byte[] payload = new byte[length];
            ByteBuffer payloadBuffer = ByteBuffer.wrap(payload);
            readFully(payloadBuffer, currentPosition + HEADER_SIZE);
            ByteBuffer.wrap(lengthBytes).putInt(length);
            CRC32C checksum = new CRC32C();
            checksum.update(lengthBytes);
            checksum.update(payload);
            if ((int) checksum.getValue() != expectedChecksum) {
                break;
            }
            ensurePositionsCapacity(offset + 1);
            positions[(int) offset] = currentPosition;
            currentPosition += HEADER_SIZE + length;
            offset++;
        }
        if (currentPosition < fileSize) {
            log.warn("Truncating WAL from {} to {} bytes due to incomplete record",
                    fileSize, currentPosition);
            var _ = channel.truncate(currentPosition);
        }
        nextOffset = offset;
        writePosition = currentPosition;
        lastForcedPosition = currentPosition;
    }

    private void readFully(ByteBuffer buffer, long position) throws IOException {
        int totalRead = 0;
        while (buffer.hasRemaining()) {
            int read = channel.read(buffer, position + totalRead);
            if (read < 0) {
                throw new IOException("Unexpected EOF");
            }
            totalRead += read;
        }
    }

}
