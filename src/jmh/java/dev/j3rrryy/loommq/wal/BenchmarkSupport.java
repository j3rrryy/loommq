package dev.j3rrryy.loommq.wal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.function.Consumer;
import java.util.zip.CRC32C;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import dev.j3rrryy.loommq.broker.wal.WalMessage;
import io.netty.buffer.Unpooled;
import org.slf4j.LoggerFactory;

public final class BenchmarkSupport {

    private static final String TOPIC = "test/topic";

    public static void silenceLogging() {
        Logger root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        root.setLevel(Level.OFF);
    }

    public static Path createTempWalPath(String prefix) throws IOException {
        return Files.createTempFile(prefix, ".wal");
    }

    public static byte[] buildRecord(int payloadSize) {
        byte[] payload = new byte[payloadSize];
        WalMessage message = new WalMessage(TOPIC, Unpooled.wrappedBuffer(payload));
        byte[] record = message.toBytes();
        var _ = message.payload().release();
        return record;
    }

    public static byte[] frame(byte[] payload) {
        byte[] lengthBytes = ByteBuffer.allocate(Integer.BYTES).putInt(payload.length).array();
        CRC32C crc = new CRC32C();
        crc.update(lengthBytes);
        crc.update(payload);
        return ByteBuffer.allocate(Integer.BYTES * 2 + payload.length)
                .putInt(payload.length)
                .putInt((int) crc.getValue())
                .put(payload)
                .array();
    }

    public static void populateWal(Path path, int recordCount, int payloadSize) throws IOException {
        byte[] record = frame(buildRecord(payloadSize));
        int entrySize = Integer.BYTES * 2 + record.length;
        ByteBuffer buffer = ByteBuffer.allocate(entrySize * recordCount);
        for (int i = 0; i < recordCount; i++) {
            buffer.put(record);
        }
        buffer.flip();
        try (FileChannel channel = FileChannel.open(path,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            while (buffer.hasRemaining()) {
                var _ = channel.write(buffer);
            }
            channel.force(false);
        }
    }

    public static final class NoopWal implements Wal {

        @Override
        public void append(byte[] payload) {
        }

        @Override
        public byte[] read(long offset) {
            return null;
        }

        @Override
        public long nextOffset() {
            return 0;
        }

        @Override
        public void replay(Consumer<byte[]> consumer) {
        }

        @Override
        public void close() {
        }

    }

}
