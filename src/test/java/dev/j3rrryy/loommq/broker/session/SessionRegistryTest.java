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
        Session session = new Session("client", 0, 10, registry);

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
        Session session = new Session("client", 0, 10, registry);
        Session other = new Session("client", 0, 10, registry);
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
        Session session = new Session("client", 0, 10, registry);
        MqttPublishMessage pending = MqttMessageBuilders.publish()
                .topicName("test/topic")
                .qos(MqttQoS.AT_MOST_ONCE)
                .payload(Unpooled.copiedBuffer("payload", StandardCharsets.UTF_8))
                .build();
        session.pendingMessages().add(pending);
        sessions.put(session);

        sessions.remove("client");

        assertThat(pending.refCnt()).isZero();
        registry.close();
    }

    @Test
    void exposesActiveSessionsGauge() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        SessionRegistry sessions = new SessionRegistry(registry);

        assertThat(registry.find("loommq.sessions.active").gauge()).isNotNull();
        sessions.put(new Session("client", 0, 10, registry));
        Gauge gauge = registry.find("loommq.sessions.active").gauge();
        assert gauge != null;
        assertThat(gauge.value()).isEqualTo(1.0);
        registry.close();
    }

}
