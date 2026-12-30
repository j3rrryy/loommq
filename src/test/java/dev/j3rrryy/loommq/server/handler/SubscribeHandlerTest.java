package dev.j3rrryy.loommq.server.handler;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;

import dev.j3rrryy.loommq.auth.AuthenticationHandler;
import dev.j3rrryy.loommq.auth.Permission;
import dev.j3rrryy.loommq.auth.User;
import dev.j3rrryy.loommq.broker.retained.RetainedMessage;
import dev.j3rrryy.loommq.broker.routing.SubscriptionRegistry;
import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.broker.wal.Qos2Record;
import dev.j3rrryy.loommq.broker.wal.WalMessage;
import dev.j3rrryy.loommq.support.InMemoryWal;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SubscribeHandlerTest {

    private SimpleMeterRegistry registry;
    private InMemoryWal wal;
    private SubscriptionRegistry subscriptions;
    private Qos2StateStore store;
    private Session session;
    private EmbeddedChannel channel;

    private static MqttSubscribeMessage subscribe(int packetId, String filter, MqttQoS qos) {
        return MqttMessageBuilders.subscribe()
                .messageId(packetId)
                .addSubscription(qos, filter)
                .build();
    }

    private static MqttSubscribeMessage subscribeWithReplay(int packetId, String filter, long offset) {
        MqttProperties properties = new MqttProperties();
        MqttProperties.UserProperties userProperties = new MqttProperties.UserProperties();
        userProperties.add("replay-from-offset", Long.toString(offset));
        properties.add(userProperties);
        return MqttMessageBuilders.subscribe()
                .messageId(packetId)
                .properties(properties)
                .addSubscription(MqttQoS.AT_MOST_ONCE, filter)
                .build();
    }

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        wal = new InMemoryWal();
        subscriptions = new SubscriptionRegistry(registry);
        store = new Qos2StateStore(wal);
        session = new Session("subscriber", 0, 10);
        User user = new User("user", "hash", List.of(new Permission(Permission.Action.ALL, "#")));
        channel = new EmbeddedChannel(new SubscribeHandler(subscriptions, wal,
                new MessageDelivery(store, registry)));
        channel.attr(AuthenticationHandler.USER_KEY).set(user);
        channel.attr(AuthenticationHandler.SESSION_KEY).set(session);
    }

    @AfterEach
    void tearDown() {
        channel.finishAndReleaseAll();
        registry.close();
    }

    @Test
    void subscribesAndAcknowledges() {
        channel.writeInbound(subscribe(1, "test/#", MqttQoS.AT_LEAST_ONCE));

        MqttSubAckMessage subAck = channel.readOutbound();
        assertThat(subAck.payload().reasonCodes()).containsExactly(1);
        assertThat(session.subscriptions()).containsEntry("test/#", 1);
        assertThat(subscriptions.findTargets("test/a", 0)).hasSize(1);
    }

    @Test
    void rejectsInvalidFilter() {
        channel.writeInbound(subscribe(1, "test/#/invalid", MqttQoS.AT_MOST_ONCE));

        MqttSubAckMessage subAck = channel.readOutbound();
        assertThat(subAck.payload().reasonCodes())
                .containsExactly(MqttReasonCodes.SubAck.TOPIC_FILTER_INVALID.byteValue() & 0xFF);
        assertThat(session.subscriptions()).isEmpty();
    }

    @Test
    void rejectsUnauthorizedFilter() {
        channel.attr(AuthenticationHandler.USER_KEY).set(new User("user", "hash",
                List.of(new Permission(Permission.Action.SUBSCRIBE, "other/#"))));

        channel.writeInbound(subscribe(1, "test/#", MqttQoS.AT_MOST_ONCE));

        MqttSubAckMessage subAck = channel.readOutbound();
        assertThat(subAck.payload().reasonCodes())
                .containsExactly(MqttReasonCodes.SubAck.NOT_AUTHORIZED.byteValue() & 0xFF);
        assertThat(session.subscriptions()).isEmpty();
    }

    @Test
    void supportsSharedSubscriptions() {
        channel.writeInbound(subscribe(1, "$share/group/test/#", MqttQoS.AT_MOST_ONCE));

        MqttSubAckMessage subAck = channel.readOutbound();
        assertThat(subAck.payload().reasonCodes()).containsExactly(0);
        assertThat(session.subscriptions()).containsEntry("$share/group/test/#", 0);
        assertThat(subscriptions.findTargets("test/a", 0)).hasSize(1);
    }

    @Test
    void handlesMultipleSubscriptionsWithMixedResults() {
        MqttSubscribeMessage message = MqttMessageBuilders.subscribe()
                .messageId(5)
                .addSubscription(MqttQoS.AT_MOST_ONCE, "a/#")
                .addSubscription(MqttQoS.AT_LEAST_ONCE, "b/#")
                .addSubscription(MqttQoS.EXACTLY_ONCE, "bad/#/filter")
                .build();

        channel.writeInbound(message);

        MqttSubAckMessage subAck = channel.readOutbound();
        assertThat(subAck.payload().reasonCodes()).containsExactly(0, 1,
                MqttReasonCodes.SubAck.TOPIC_FILTER_INVALID.byteValue() & 0xFF);
    }

    @Test
    void sendsRetainedMessagesOnSubscribe() {
        ByteBuf payload = Unpooled.copiedBuffer("retained", StandardCharsets.UTF_8);
        subscriptions.storeRetained("test/a", new RetainedMessage(payload, 0, 0));

        channel.writeInbound(subscribe(1, "test/#", MqttQoS.AT_MOST_ONCE));

        MqttSubAckMessage subAck = channel.readOutbound();
        MqttPublishMessage retained = channel.readOutbound();
        assertThat(subAck).isNotNull();
        assertThat(retained.fixedHeader().isRetain()).isTrue();
        assertThat(retained.payload().toString(StandardCharsets.UTF_8)).isEqualTo("retained");
        ReferenceCountUtil.release(subAck);
        ReferenceCountUtil.release(retained);
    }

    @Test
    void sendsRetainedMessagesWithPacketIdForQos1() {
        ByteBuf payload = Unpooled.copiedBuffer("retained", StandardCharsets.UTF_8);
        subscriptions.storeRetained("test/a", new RetainedMessage(payload, 1, 0));

        channel.writeInbound(subscribe(1, "test/#", MqttQoS.AT_LEAST_ONCE));

        MqttSubAckMessage subAck = channel.readOutbound();
        MqttPublishMessage retained = channel.readOutbound();
        assertThat(retained.fixedHeader().qosLevel()).isEqualTo(MqttQoS.AT_LEAST_ONCE);
        assertThat(retained.variableHeader().packetId()).isPositive();
        ReferenceCountUtil.release(subAck);
        ReferenceCountUtil.release(retained);
    }

    @Test
    void retainedMessagesRespectSubscriptionQosAndCountAsInFlight() {
        ByteBuf payload = Unpooled.copiedBuffer("retained", StandardCharsets.UTF_8);
        subscriptions.storeRetained("test/a", new RetainedMessage(payload, 2, 0));

        channel.writeInbound(subscribe(1, "test/#", MqttQoS.AT_LEAST_ONCE));

        channel.readOutbound();
        MqttPublishMessage retained = channel.readOutbound();
        assertThat(retained.fixedHeader().qosLevel()).isEqualTo(MqttQoS.AT_LEAST_ONCE);
        assertThat(retained.fixedHeader().isRetain()).isTrue();
        assertThat(session.inFlightCount()).isEqualTo(1);
        assertThat(subscriptions.retainedCount()).isEqualTo(1);
        ReferenceCountUtil.release(retained);
    }

    @Test
    void retainedQos2MessageIsTrackedForRetransmission() {
        ByteBuf payload = Unpooled.copiedBuffer("retained", StandardCharsets.UTF_8);
        subscriptions.storeRetained("test/a", new RetainedMessage(payload, 2, 0));

        channel.writeInbound(subscribe(1, "test/a", MqttQoS.EXACTLY_ONCE));

        channel.readOutbound();
        MqttPublishMessage retained = channel.readOutbound();
        assertThat(store.isAwaitingPubRec("subscriber", retained.variableHeader().packetId())).isTrue();
        ReferenceCountUtil.release(retained);
    }

    @Test
    void replaysMatchingMessagesFromOffset() throws InterruptedException {
        appendMessage("test/a", "one");
        appendMessage("other/a", "skip");
        appendMessage("test/b", "two");
        wal.append(new Qos2Record("client", 1, Qos2Record.Phase.INBOUND_RECEIVED).toBytes());

        channel.writeInbound(subscribeWithReplay(1, "test/#", 0));

        MqttSubAckMessage subAck = channel.readOutbound();
        assertThat(subAck).isNotNull();
        MqttMessage first = awaitOutbound();
        MqttMessage second = awaitOutbound();
        assertThat(first).isInstanceOf(MqttPublishMessage.class);
        assertThat(second).isInstanceOf(MqttPublishMessage.class);
        assertThat(((MqttPublishMessage) first).payload().toString(StandardCharsets.UTF_8)).isEqualTo("one");
        assertThat(((MqttPublishMessage) second).payload().toString(StandardCharsets.UTF_8)).isEqualTo("two");
        ReferenceCountUtil.release(subAck);
        ReferenceCountUtil.release(first);
        ReferenceCountUtil.release(second);
    }

    @Test
    void ignoresInvalidReplayOffset() {
        channel.writeInbound(subscribeWithReplay(1, "test/#", -1));

        MqttSubAckMessage subAck = channel.readOutbound();
        assertThat(subAck).isNotNull();
        Object replayed = channel.readOutbound();
        assertThat(replayed).isNull();
    }

    private void appendMessage(String topic, String payload) {
        ByteBuf buffer = Unpooled.copiedBuffer(payload, StandardCharsets.UTF_8);
        WalMessage message = new WalMessage(topic, buffer);
        wal.append(message.toBytes());
        buffer.release();
    }

    @SuppressWarnings("BusyWait")
    private MqttMessage awaitOutbound() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            channel.runPendingTasks();
            Object outbound = channel.readOutbound();
            if (outbound != null) {
                return (MqttMessage) outbound;
            }
            Thread.sleep(10);
        }
        return null;
    }

}
