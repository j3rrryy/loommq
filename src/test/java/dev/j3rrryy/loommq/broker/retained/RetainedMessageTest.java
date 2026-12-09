package dev.j3rrryy.loommq.broker.retained;

import static org.assertj.core.api.Assertions.assertThat;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.Test;

class RetainedMessageTest {

    @Test
    void delegatesReferenceCountingToPayload() {
        ByteBuf payload = Unpooled.buffer();
        RetainedMessage message = new RetainedMessage(payload, 1, 0);

        assertThat(message.refCnt()).isEqualTo(1);
        assertThat(message.retain()).isSameAs(message);
        assertThat(message.refCnt()).isEqualTo(2);
        assertThat(message.release()).isFalse();
        assertThat(message.release()).isTrue();
    }

    @Test
    void supportsRetainAndReleaseIncrement() {
        ByteBuf payload = Unpooled.buffer();
        RetainedMessage message = new RetainedMessage(payload, 0, 0);

        assertThat(message.retain(2)).isSameAs(message);
        assertThat(message.refCnt()).isEqualTo(3);
        assertThat(message.release(2)).isFalse();
        assertThat(message.release()).isTrue();
    }

    @Test
    void supportsTouch() {
        ByteBuf payload = Unpooled.buffer();
        RetainedMessage message = new RetainedMessage(payload, 0, 0);

        assertThat(message.touch()).isSameAs(message);
        assertThat(message.touch("hint")).isSameAs(message);
        message.release();
    }

}
