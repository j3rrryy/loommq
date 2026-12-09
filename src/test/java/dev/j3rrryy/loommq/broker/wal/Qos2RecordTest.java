package dev.j3rrryy.loommq.broker.wal;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.Test;

class Qos2RecordTest {

    @Test
    void roundTripsAllPhases() {
        for (Qos2Record.Phase phase : Qos2Record.Phase.values()) {
            Qos2Record record = new Qos2Record("client-1", 42, phase);

            Qos2Record decoded = Qos2Record.fromBytes(record.toBytes());

            assertThat(decoded).isEqualTo(record);
        }
    }

    @Test
    void returnsNullForMessageRecord() {
        WalMessage message = new WalMessage("test/topic", Unpooled.buffer());

        assertThat(Qos2Record.fromBytes(message.toBytes())).isNull();
        message.payload().release();
    }

    @Test
    void returnsNullForTruncatedRecord() {
        assertThat(Qos2Record.fromBytes(new byte[]{1, 2, 3})).isNull();
    }

    @Test
    void returnsNullForUnknownPhase() {
        ByteBuffer buffer = ByteBuffer.allocate(13);
        buffer.putInt(-1);
        buffer.put((byte) 99);
        buffer.putInt(0);
        buffer.putInt(1);

        assertThat(Qos2Record.fromBytes(buffer.array())).isNull();
    }

    @Test
    void returnsNullForNegativeClientIdLength() {
        ByteBuffer buffer = ByteBuffer.allocate(13);
        buffer.putInt(-1);
        buffer.put((byte) 1);
        buffer.putInt(-1);
        buffer.putInt(1);

        assertThat(Qos2Record.fromBytes(buffer.array())).isNull();
    }

    @Test
    void returnsNullForClientIdLengthBeyondPayload() {
        ByteBuffer buffer = ByteBuffer.allocate(13);
        buffer.putInt(-1);
        buffer.put((byte) 1);
        buffer.putInt(100);
        buffer.putInt(1);

        assertThat(Qos2Record.fromBytes(buffer.array())).isNull();
    }

    @Test
    void returnsNullForInvalidPacketId() {
        Qos2Record record = new Qos2Record("client", 70000, Qos2Record.Phase.INBOUND_RECEIVED);

        assertThat(Qos2Record.fromBytes(record.toBytes())).isNull();
    }

    @Test
    void encodesUtf8ClientId() {
        Qos2Record record = new Qos2Record("клиент", 7, Qos2Record.Phase.CLEAR);

        Qos2Record decoded = Qos2Record.fromBytes(record.toBytes());

        assertThat(decoded).isNotNull();
        assertThat(decoded.clientId()).isEqualTo("клиент");
        assertThat(decoded.clientId().getBytes(StandardCharsets.UTF_8)).hasSize(12);
    }

}
