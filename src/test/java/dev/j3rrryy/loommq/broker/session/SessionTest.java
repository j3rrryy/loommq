package dev.j3rrryy.loommq.broker.session;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.List;

import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.jupiter.api.Test;

class SessionTest {

    private static MqttPublishMessage publish(String payload) {
        return MqttMessageBuilders.publish()
                .topicName("test/topic")
                .qos(MqttQoS.AT_LEAST_ONCE)
                .payload(Unpooled.copiedBuffer(payload, StandardCharsets.UTF_8))
                .build();
    }

    private static Session saturatedSession() {
        Session session = new Session("client", 60, 1);
        session.acquireInFlightSlot();
        return session;
    }

    @Test
    void managesSubscriptions() {
        Session session = new Session("client", 60, 10);

        session.addSubscription("test/#", 1);
        assertThat(session.subscriptions()).containsEntry("test/#", 1);

        session.removeSubscription("test/#");
        assertThat(session.subscriptions()).isEmpty();
    }

    @Test
    void normalizesZeroReceiveMaximum() {
        Session session = new Session("client", 0, 0);

        assertThat(session.receiveMaximum()).isEqualTo(65535);
    }

    @Test
    void queuesMessagesWhileInFlightLimitIsReached() {
        Session session = saturatedSession();
        MqttPublishMessage first = publish("first");
        MqttPublishMessage second = publish("second");

        assertThat(session.admit(first)).isEqualTo(Session.Admission.QUEUED);
        assertThat(session.admit(second)).isEqualTo(Session.Admission.QUEUED_AGAIN);
        assertThat(session.inFlightCount()).isEqualTo(1);
        assertThat(session.pendingCount()).isEqualTo(2);

        session.clearPending();
    }

    @Test
    void releasesSlotAndDrainsQueueInOrder() {
        Session session = saturatedSession();
        MqttPublishMessage first = publish("first");
        MqttPublishMessage second = publish("second");
        session.admit(first);
        session.admit(second);

        List<MqttPublishMessage> ready = session.releaseInFlightSlot();

        assertThat(ready).containsExactly(first);
        assertThat(session.inFlightCount()).isEqualTo(1);
        assertThat(session.pendingCount()).isEqualTo(1);

        assertThat(session.releaseInFlightSlot()).containsExactly(second);
        assertThat(session.pendingCount()).isZero();

        first.release();
        second.release();
    }

    @Test
    void releasesSlotWithoutQueue() {
        Session session = new Session("client", 60, 1);
        session.acquireInFlightSlot();

        assertThat(session.releaseInFlightSlot()).isEmpty();
        assertThat(session.releaseInFlightSlot()).isEmpty();
        assertThat(session.inFlightCount()).isZero();
    }

    @Test
    void dropsMessagesWhenQueueIsFull() {
        Session session = saturatedSession();
        assertThat(session.admit(publish("first in queue"))).isEqualTo(Session.Admission.QUEUED);
        for (int i = 1; i < Session.MAX_PENDING_MESSAGES; i++) {
            assertThat(session.admit(publish("queued"))).isEqualTo(Session.Admission.QUEUED_AGAIN);
        }

        MqttPublishMessage overflow = publish("overflow");
        assertThat(session.admit(overflow)).isEqualTo(Session.Admission.DROPPED);
        assertThat(overflow.refCnt()).isEqualTo(1);
        assertThat(session.pendingCount()).isEqualTo(Session.MAX_PENDING_MESSAGES);

        overflow.release();
        session.clearPending();
    }

    @Test
    void resetsForReconnectAndReleasesPendingMessages() {
        Session session = saturatedSession();
        MqttPublishMessage pending = publish("pending");
        session.admit(pending);

        session.resetForReconnect(5);

        assertThat(session.receiveMaximum()).isEqualTo(5);
        assertThat(session.inFlightCount()).isZero();
        assertThat(session.pendingCount()).isZero();
        assertThat(pending.refCnt()).isZero();
    }

    @Test
    void tracksAttachedChannel() {
        Session session = new Session("client", 60, 10);
        EmbeddedChannel first = new EmbeddedChannel();
        EmbeddedChannel second = new EmbeddedChannel();

        assertThat(session.attach(first)).isNull();
        assertThat(session.channel()).isSameAs(first);
        assertThat(session.attach(second)).isSameAs(first);
        assertThat(session.detach(first)).isFalse();
        assertThat(session.detach(second)).isTrue();
        assertThat(session.channel()).isNull();

        first.finishAndReleaseAll();
        second.finishAndReleaseAll();
    }

    @Test
    void clearsPendingMessages() {
        Session session = saturatedSession();
        MqttPublishMessage first = publish("first");
        MqttPublishMessage second = publish("second");
        session.admit(first);
        session.admit(second);

        session.clearPending();

        assertThat(first.refCnt()).isZero();
        assertThat(second.refCnt()).isZero();
    }

}
