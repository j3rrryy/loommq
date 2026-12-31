package dev.j3rrryy.loommq.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileWalTest {

    @TempDir
    private Path tempDir;

    private static byte[] record(byte[] payload) {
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

    private static byte[] concat(byte[]... parts) {
        int size = 0;
        for (byte[] part : parts) {
            size += part.length;
        }
        ByteBuffer buffer = ByteBuffer.allocate(size);
        for (byte[] part : parts) {
            buffer.put(part);
        }
        return buffer.array();
    }

    @Test
    void appendsAndReadsRecords() {
        Path path = tempDir.resolve("wal.log");
        try (FileWal wal = new FileWal(path, new SimpleMeterRegistry())) {
            wal.append("first".getBytes(StandardCharsets.UTF_8));
            wal.append("second".getBytes(StandardCharsets.UTF_8));

            assertThat(wal.nextOffset()).isEqualTo(2);
            assertThat(wal.read(0)).isEqualTo("first".getBytes(StandardCharsets.UTF_8));
            assertThat(wal.read(1)).isEqualTo("second".getBytes(StandardCharsets.UTF_8));
            assertThat(wal.read(2)).isNull();
            assertThat(wal.read(-1)).isNull();
        }
    }

    @Test
    void recoversOffsetsAfterReopen() {
        Path path = tempDir.resolve("wal.log");
        try (FileWal wal = new FileWal(path, new SimpleMeterRegistry())) {
            wal.append("one".getBytes(StandardCharsets.UTF_8));
            wal.append("two".getBytes(StandardCharsets.UTF_8));
        }

        try (FileWal wal = new FileWal(path, new SimpleMeterRegistry())) {
            assertThat(wal.nextOffset()).isEqualTo(2);
            assertThat(wal.read(1)).isEqualTo("two".getBytes(StandardCharsets.UTF_8));
            wal.append("three".getBytes(StandardCharsets.UTF_8));
            assertThat(wal.read(2)).isEqualTo("three".getBytes(StandardCharsets.UTF_8));
        }
    }

    @Test
    void truncatesIncompleteHeaderOnRecovery() throws IOException {
        Path path = tempDir.resolve("wal.log");
        byte[] valid = record("valid".getBytes(StandardCharsets.UTF_8));
        Files.write(path, concat(valid, new byte[]{0, 0}));

        try (FileWal wal = new FileWal(path, new SimpleMeterRegistry())) {
            assertThat(wal.nextOffset()).isEqualTo(1);
            assertThat(wal.read(0)).isEqualTo("valid".getBytes(StandardCharsets.UTF_8));
        }
        assertThat(Files.size(path)).isEqualTo(valid.length);
    }

    @Test
    void truncatesIncompletePayloadOnRecovery() throws IOException {
        Path path = tempDir.resolve("wal.log");
        byte[] valid = record("valid".getBytes(StandardCharsets.UTF_8));
        byte[] incomplete = ByteBuffer.allocate(4 + 3).putInt(10).put(new byte[]{1, 2, 3}).array();
        Files.write(path, concat(valid, incomplete));

        try (FileWal wal = new FileWal(path, new SimpleMeterRegistry())) {
            assertThat(wal.nextOffset()).isEqualTo(1);
        }
        assertThat(Files.size(path)).isEqualTo(valid.length);
    }

    @Test
    void truncatesGarbageFileToZero() throws IOException {
        Path path = tempDir.resolve("wal.log");
        Files.write(path, new byte[]{1, 2, 3, 4, 5});

        try (FileWal wal = new FileWal(path, new SimpleMeterRegistry())) {
            assertThat(wal.nextOffset()).isZero();
        }
        assertThat(Files.size(path)).isZero();
    }

    @Test
    void truncatesRecordWithInvalidChecksum() throws IOException {
        Path path = tempDir.resolve("wal.log");
        byte[] valid = record("valid".getBytes(StandardCharsets.UTF_8));
        byte[] badPayload = new byte[10];
        byte[] bad = ByteBuffer.allocate(8 + badPayload.length)
                .putInt(badPayload.length)
                .putInt(0x12345678)
                .put(badPayload)
                .array();
        Files.write(path, concat(valid, bad));

        try (FileWal wal = new FileWal(path, new SimpleMeterRegistry())) {
            assertThat(wal.nextOffset()).isEqualTo(1);
            assertThat(wal.read(0)).isEqualTo("valid".getBytes(StandardCharsets.UTF_8));
        }
        assertThat(Files.size(path)).isEqualTo(valid.length);
    }

    @Test
    void replaysRecordsInOrderAndSkipsTruncatedTail() throws IOException {
        Path path = tempDir.resolve("wal.log");
        byte[] first = record("first".getBytes(StandardCharsets.UTF_8));
        byte[] second = record("second".getBytes(StandardCharsets.UTF_8));
        Files.write(path, concat(first, second, new byte[]{0, 0, 0}));

        List<byte[]> replayed = new ArrayList<>();
        try (FileWal wal = new FileWal(path, new SimpleMeterRegistry())) {
            wal.replay(replayed::add);
        }

        assertThat(replayed).containsExactly(
                "first".getBytes(StandardCharsets.UTF_8),
                "second".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void rejectsOversizedRecord() {
        Path path = tempDir.resolve("wal.log");
        try (FileWal wal = new FileWal(path, new SimpleMeterRegistry())) {
            byte[] payload = new byte[10 * 1024 * 1024 + 1];
            assertThatThrownBy(() -> wal.append(payload))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void appendAfterCloseFailsAndCountsFailure() {
        Path path = tempDir.resolve("wal.log");
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        FileWal wal = new FileWal(path, registry);
        wal.close();

        assertThatThrownBy(() -> wal.append(new byte[]{1}))
                .isInstanceOf(UncheckedIOException.class);
        assertThat(registry.counter("loommq.wal.append.failures").count()).isEqualTo(1.0);
    }

}
