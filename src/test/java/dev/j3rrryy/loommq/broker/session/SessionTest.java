package dev.j3rrryy.loommq.broker.session;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;

class SessionTest {

    @Test
    void managesSubscriptions() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        Session session = new Session("client", 60, 10, registry);

        session.addSubscription("test/#", 1);
        assertThat(session.subscriptions()).containsEntry("test/#", 1);

        session.removeSubscription("test/#");
        assertThat(session.subscriptions()).isEmpty();
        registry.close();
    }

    @Test
    void normalizesZeroReceiveMaximum() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        Session session = new Session("client", 0, 0, registry);

        assertThat(session.receiveMaximum()).isEqualTo(65535);
        registry.close();
    }

    @Test
    void resetsForReconnectAndReleasesPendingMessages() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        Session session = new Session("client", 60, 10, registry);
        MqttPublishMessage pending = MqttMessageBuilders.publish()
                .topicName("test/topic")
                .qos(MqttQoS.AT_LEAST_ONCE)
                .messageId(1)
                .payload(Unpooled.copiedBuffer("payload", StandardCharsets.UTF_8))
                .build();
        session.pendingMessages().add(pending);
        session.inFlightCount().set(3);

        session.resetForReconnect(5);

        assertThat(session.receiveMaximum()).isEqualTo(5);
        assertThat(session.inFlightCount().get()).isZero();
        assertThat(session.pendingMessages()).isEmpty();
        assertThat(pending.refCnt()).isZero();
        registry.close();
    }

    @Test
    void clearsPendingMessages() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        Session session = new Session("client", 0, 10, registry);
        MqttPublishMessage first = MqttMessageBuilders.publish()
                .topicName("test/topic")
                .qos(MqttQoS.AT_MOST_ONCE)
                .payload(Unpooled.copiedBuffer("first", StandardCharsets.UTF_8))
                .build();
        MqttPublishMessage second = MqttMessageBuilders.publish()
                .topicName("test/topic")
                .qos(MqttQoS.AT_MOST_ONCE)
                .payload(Unpooled.copiedBuffer("second", StandardCharsets.UTF_8))
                .build();
        session.pendingMessages().add(first);
        session.pendingMessages().add(second);

        session.clearPending();

        assertThat(first.refCnt()).isZero();
        assertThat(second.refCnt()).isZero();
        registry.close();
    }

    @Test
    void removesQueueMetric() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        Session session = new Session("client", 0, 10, registry);
        assertThat(registry.find("loommq.queue.size").gauge()).isNotNull();

        session.removeMetrics(registry);

        assertThat(registry.find("loommq.queue.size").gauge()).isNull();
        registry.close();
    }

}
