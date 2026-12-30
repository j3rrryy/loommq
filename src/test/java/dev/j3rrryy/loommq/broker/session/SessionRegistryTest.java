package dev.j3rrryy.loommq.broker.session;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;

class SessionRegistryTest {

    @Test
    void storesAndRemovesSessions() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        SessionRegistry sessions = new SessionRegistry(registry);
        Session session = new Session("client", 0, 10);

        sessions.put(session);
        assertThat(sessions.get("client")).isSameAs(session);

        sessions.remove("client");
        assertThat(sessions.get("client")).isNull();
        registry.close();
    }

    @Test
    void removesOnlyMatchingSession() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        SessionRegistry sessions = new SessionRegistry(registry);
        Session session = new Session("client", 0, 10);
        Session other = new Session("client", 0, 10);
        sessions.put(session);

        sessions.remove("client", other);

        assertThat(sessions.get("client")).isSameAs(session);
        sessions.remove("client", session);
        assertThat(sessions.get("client")).isNull();
        registry.close();
    }

    @Test
    void releasesPendingMessagesOnRemove() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        SessionRegistry sessions = new SessionRegistry(registry);
        Session session = new Session("client", 0, 1);
        MqttPublishMessage sent = MqttMessageBuilders.publish()
                .topicName("test/topic")
                .qos(MqttQoS.AT_LEAST_ONCE)
                .payload(Unpooled.copiedBuffer("sent", StandardCharsets.UTF_8))
                .build();
        MqttPublishMessage pending = MqttMessageBuilders.publish()
                .topicName("test/topic")
                .qos(MqttQoS.AT_LEAST_ONCE)
                .payload(Unpooled.copiedBuffer("pending", StandardCharsets.UTF_8))
                .build();
        assertThat(session.admit(sent)).isEqualTo(Session.Admission.SENT);
        assertThat(session.admit(pending)).isEqualTo(Session.Admission.QUEUED);
        sessions.put(session);

        sessions.remove("client");

        assertThat(pending.refCnt()).isZero();
        assertThat(sent.refCnt()).isEqualTo(1);
        sent.release();
        registry.close();
    }

    @Test
    void exposesTotalQueuedMessagesAcrossSessions() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        SessionRegistry sessions = new SessionRegistry(registry);
        Session sender = new Session("sender", 0, 1);
        Session receiver = new Session("receiver", 0, 1);
        sender.acquireInFlightSlot();
        MqttPublishMessage queued = MqttMessageBuilders.publish()
                .topicName("test/topic")
                .qos(MqttQoS.AT_LEAST_ONCE)
                .payload(Unpooled.copiedBuffer("queued", StandardCharsets.UTF_8))
                .build();
        sessions.put(sender);
        sessions.put(receiver);
        Gauge gauge = registry.find("loommq.queue.size").gauge();
        assert gauge != null;
        assertThat(gauge.value()).isZero();
        assertThat(gauge.getId().getTags()).isEmpty();

        sender.admit(queued);

        assertThat(gauge.value()).isEqualTo(1.0);

        sessions.remove("sender");

        assertThat(gauge.value()).isZero();
        assertThat(queued.refCnt()).isZero();
        registry.close();
    }

    @Test
    void exposesActiveSessionsGauge() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        SessionRegistry sessions = new SessionRegistry(registry);

        assertThat(registry.find("loommq.sessions.active").gauge()).isNotNull();
        sessions.put(new Session("client", 0, 10));
        Gauge gauge = registry.find("loommq.sessions.active").gauge();
        assert gauge != null;
        assertThat(gauge.value()).isEqualTo(1.0);
        registry.close();
    }

}
