package dev.j3rrryy.loommq.server.handler;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;

import dev.j3rrryy.loommq.auth.AuthenticationHandler;
import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.broker.wal.Qos2Record;
import dev.j3rrryy.loommq.support.InMemoryWal;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class MessageDeliveryTest {

    private SimpleMeterRegistry registry;
    private Qos2StateStore store;
    private MessageDelivery delivery;
    private EmbeddedChannel channel;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        store = new Qos2StateStore(new InMemoryWal());
        delivery = new MessageDelivery(store, registry);
        channel = new EmbeddedChannel();
        channel.attr(AuthenticationHandler.SESSION_KEY).set(new Session("subscriber", 60, 10));
    }

    @AfterEach
    void tearDown() {
        channel.finishAndReleaseAll();
        registry.close();
    }

    private MqttPublishMessage deliver() {
        delivery.deliver(channel, "test/a", MqttQoS.AT_LEAST_ONCE.value(), false,
                Unpooled.copiedBuffer("payload", StandardCharsets.UTF_8));
        return channel.readOutbound();
    }

    @Test
    void assignsAscendingPacketIds() {
        MqttPublishMessage first = deliver();
        MqttPublishMessage second = deliver();

        assertThat(first.variableHeader().packetId()).isEqualTo(1);
        assertThat(second.variableHeader().packetId()).isEqualTo(2);
        assertThat(registry.counter("loommq.messages.deliver").count()).isEqualTo(2.0);
        ReferenceCountUtil.release(first);
        ReferenceCountUtil.release(second);
    }

    @Test
    void skipsPacketIdPendingRetransmission() {
        store.trackOutbound("subscriber", 1,
                new Qos2Record.OutboundMessage("test/a", "pending".getBytes(StandardCharsets.UTF_8), false));

        MqttPublishMessage delivered = deliver();

        assertThat(delivered.variableHeader().packetId()).isEqualTo(2);
        ReferenceCountUtil.release(delivered);
    }

}
