package dev.j3rrryy.loommq.broker.wal;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.Test;

class WalMessageTest {

    @Test
    void roundTripsTopicAndPayload() {
        ByteBuf payload = Unpooled.copiedBuffer("payload", StandardCharsets.UTF_8);
        WalMessage message = new WalMessage("test/topic", payload);

        WalMessage decoded = WalMessage.fromBytes(message.toBytes());

        assertThat(decoded).isNotNull();
        assertThat(decoded.topic()).isEqualTo("test/topic");
        assertThat(decoded.payload().toString(StandardCharsets.UTF_8)).isEqualTo("payload");
        decoded.payload().release();
        payload.release();
    }

    @Test
    void returnsNullForQos2Record() {
        Qos2Record record = new Qos2Record("client", 1, Qos2Record.Phase.INBOUND_RECEIVED);

        assertThat(WalMessage.fromBytes(record.toBytes())).isNull();
    }

    @Test
    void returnsNullForTruncatedBytes() {
        assertThat(WalMessage.fromBytes(new byte[]{1, 2})).isNull();
    }

    @Test
    void returnsNullForNegativeTopicLength() {
        byte[] bytes = ByteBuffer.allocate(4).putInt(-1).array();

        assertThat(WalMessage.fromBytes(bytes)).isNull();
    }

    @Test
    void returnsNullForTopicLengthBeyondPayload() {
        byte[] bytes = ByteBuffer.allocate(8).putInt(100).putInt(1).array();

        assertThat(WalMessage.fromBytes(bytes)).isNull();
    }

}
