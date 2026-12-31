package dev.j3rrryy.loommq.server.handler;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;

import dev.j3rrryy.loommq.auth.AuthenticationHandler;
import dev.j3rrryy.loommq.broker.routing.SubscriptionRegistry;
import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.broker.wal.Qos2Record;
import dev.j3rrryy.loommq.server.pipeline.IngressProcessor;
import dev.j3rrryy.loommq.server.pipeline.InlineIngressPipeline;
import dev.j3rrryy.loommq.support.InMemoryWal;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageFactory;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPubReplyMessageVariableHeader;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class Qos2HandlerTest {

    private SimpleMeterRegistry registry;
    private Qos2StateStore store;
    private SubscriptionRegistry subscriptions;
    private Qos2Handler handler;
    private Session session;
    private EmbeddedChannel channel;

    private static MqttMessage pubRel(int packetId) {
        return MqttMessageFactory.newMessage(
                new MqttFixedHeader(MqttMessageType.PUBREL, false, MqttQoS.AT_LEAST_ONCE, false, 2),
                MqttMessageIdVariableHeader.from(packetId),
                null);
    }

    private static MqttMessage pubRec(int packetId) {
        return MqttMessageFactory.newMessage(
                new MqttFixedHeader(MqttMessageType.PUBREC, false, MqttQoS.AT_MOST_ONCE, false, 2),
                MqttMessageIdVariableHeader.from(packetId),
                null);
    }

    private static MqttMessage pubComp(int packetId) {
        return MqttMessageFactory.newMessage(
                new MqttFixedHeader(MqttMessageType.PUBCOMP, false, MqttQoS.AT_MOST_ONCE, false, 2),
                MqttMessageIdVariableHeader.from(packetId),
                null);
    }

    private static MqttMessage pubAck(int packetId) {
        return MqttMessageBuilders.pubAck().packetId(packetId).build();
    }

    private static MqttPublishMessage publish(int packetId, String payload) {
        return MqttMessageBuilders.publish()
                .topicName("test/topic")
                .qos(MqttQoS.EXACTLY_ONCE)
                .messageId(packetId)
                .payload(Unpooled.copiedBuffer(payload, StandardCharsets.UTF_8))
                .build();
    }

    private void trackOutbound(int packetId) {
        store.trackOutbound("client", packetId,
                new Qos2Record.OutboundMessage("test/topic", "payload".getBytes(StandardCharsets.UTF_8), false));
    }

    private Qos2Handler newHandler(InMemoryWal wal) {
        MessageDelivery delivery = new MessageDelivery(store, registry);
        IngressProcessor processor = new IngressProcessor(subscriptions, store, wal, delivery, registry);
        return new Qos2Handler(store, new InlineIngressPipeline(processor), registry);
    }

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        subscriptions = new SubscriptionRegistry(registry);
        InMemoryWal wal = new InMemoryWal();
        store = new Qos2StateStore(wal);
        handler = newHandler(wal);
        session = new Session("client", 0, 10);
        channel = new EmbeddedChannel(handler);
        channel.attr(AuthenticationHandler.SESSION_KEY).set(session);
    }

    @AfterEach
    void tearDown() {
        channel.finishAndReleaseAll();
        registry.close();
    }

    @Test
    void pubRelCompletesInboundMessage() {
        store.registerIncoming("client", 7);

        channel.writeInbound(pubRel(7));

        MqttMessage response = channel.readOutbound();
        assertThat(response.fixedHeader().messageType()).isEqualTo(MqttMessageType.PUBCOMP);
        assertThat(((MqttMessageIdVariableHeader) response.variableHeader()).messageId()).isEqualTo(7);
        assertThat(store.isIncomingPending("client", 7)).isFalse();
        ReferenceCountUtil.release(response);
    }

    @Test
    void pubRelForUnknownPacketStillReturnsPubComp() {
        channel.writeInbound(pubRel(8));

        MqttMessage response = channel.readOutbound();
        assertThat(response.fixedHeader().messageType()).isEqualTo(MqttMessageType.PUBCOMP);
        ReferenceCountUtil.release(response);
    }

    @Test
    void pubRecMovesOutboundToAwaitingPubComp() {
        trackOutbound(9);

        channel.writeInbound(pubRec(9));

        MqttMessage response = channel.readOutbound();
        assertThat(response.fixedHeader().messageType()).isEqualTo(MqttMessageType.PUBREL);
        assertThat(store.isAwaitingPubRec("client", 9)).isFalse();
        assertThat(store.isAwaitingPubComp("client", 9)).isTrue();
        ReferenceCountUtil.release(response);
    }

    @Test
    void pubCompCompletesOutboundAndReleasesInFlightSlot() {
        trackOutbound(9);
        session.acquireInFlightSlot();

        channel.writeInbound(pubComp(9));

        assertThat(store.isOutboundPending("client", 9)).isFalse();
        Object outbound = channel.readOutbound();
        assertThat(outbound).isNull();
        assertThat(session.inFlightCount()).isZero();
    }

    @Test
    void unknownPubCompDoesNotMakeInFlightNegative() {
        channel.writeInbound(pubComp(99));

        assertThat(session.inFlightCount()).isZero();
    }

    @Test
    void rejectedPubRecDiscardsOutboundMessage() {
        trackOutbound(9);
        session.acquireInFlightSlot();
        MqttMessage rejected = new MqttMessage(
                new MqttFixedHeader(MqttMessageType.PUBREC, false, MqttQoS.AT_MOST_ONCE, false, 3),
                new MqttPubReplyMessageVariableHeader(9, (byte) 0x80, MqttProperties.NO_PROPERTIES));

        channel.writeInbound(rejected);

        Object outbound = channel.readOutbound();
        assertThat(outbound).isNull();
        assertThat(store.isOutboundPending("client", 9)).isFalse();
        assertThat(session.inFlightCount()).isZero();
    }

    @Test
    void pubAckReleasesInFlightSlotAndFlushesPendingQueue() {
        Session limited = saturatedSession("limited", 1);
        MqttPublishMessage pending = publish(2, "queued");
        assertThat(limited.admit(pending)).isEqualTo(Session.Admission.QUEUED);

        channel.writeInbound(pubAck(1));

        MqttMessage flushed = channel.readOutbound();
        assertThat(flushed).isSameAs(pending);
        assertThat(limited.pendingCount()).isZero();
        assertThat(limited.inFlightCount()).isEqualTo(1);
        ReferenceCountUtil.release(flushed);
    }

    @Test
    void flushesPendingQueueUntilReceiveMaximum() {
        Session limited = saturatedSession("limited", 2);
        limited.acquireInFlightSlot();
        MqttPublishMessage first = publish(2, "first");
        MqttPublishMessage second = publish(3, "second");
        MqttPublishMessage third = publish(4, "third");
        assertThat(limited.admit(first)).isEqualTo(Session.Admission.QUEUED);
        limited.admit(second);
        limited.admit(third);

        channel.writeInbound(pubAck(1));

        assertThat(limited.inFlightCount()).isEqualTo(2);
        assertThat(limited.pendingCount()).isEqualTo(2);
        MqttMessage flushedFirst = channel.readOutbound();
        Object flushedSecond = channel.readOutbound();
        assertThat(flushedFirst).isSameAs(first);
        assertThat(flushedSecond).isNull();
        ReferenceCountUtil.release(flushedFirst);

        channel.writeInbound(pubAck(1));

        MqttMessage flushedNext = channel.readOutbound();
        assertThat(flushedNext).isSameAs(second);
        assertThat(limited.pendingCount()).isEqualTo(1);
        limited.clearPending();
        ReferenceCountUtil.release(flushedNext);
    }

    @Test
    void tracksInboundStateThroughStore() {
        store.registerIncoming("client", 5);

        assertThat(store.isIncomingPending("client", 5)).isTrue();
    }

    @Test
    void clearIncomingDropsStateOfClosedConnection() {
        store.registerIncoming("client", 5);
        store.registerIncoming("client", 6);

        store.clearIncoming("client");

        assertThat(store.isIncomingPending("client", 5)).isFalse();
        assertThat(store.isIncomingPending("client", 6)).isFalse();
    }

    private Session saturatedSession(String clientId, int receiveMaximum) {
        Session limited = new Session(clientId, 0, receiveMaximum);
        limited.acquireInFlightSlot();
        channel.attr(AuthenticationHandler.SESSION_KEY).set(limited);
        return limited;
    }

    @Test
    void retransmitsPendingPublishWithDupFlag() {
        store.trackOutbound("client", 11,
                new Qos2Record.OutboundMessage("test/a", "payload".getBytes(StandardCharsets.UTF_8), false));

        handler.retransmit(channel.pipeline().context(Qos2Handler.class), "client");

        MqttPublishMessage resent = channel.readOutbound();
        assertThat(resent.fixedHeader().messageType()).isEqualTo(MqttMessageType.PUBLISH);
        assertThat(resent.fixedHeader().isDup()).isTrue();
        assertThat(resent.fixedHeader().qosLevel()).isEqualTo(MqttQoS.EXACTLY_ONCE);
        assertThat(resent.variableHeader().packetId()).isEqualTo(11);
        assertThat(resent.variableHeader().topicName()).isEqualTo("test/a");
        assertThat(resent.payload().toString(StandardCharsets.UTF_8)).isEqualTo("payload");
        assertThat(session.inFlightCount()).isEqualTo(1);
        ReferenceCountUtil.release(resent);
    }

    @Test
    void retransmitsPubRelForAwaitingPubComp() {
        store.trackOutbound("client", 12,
                new Qos2Record.OutboundMessage("test/a", "payload".getBytes(StandardCharsets.UTF_8), false));
        store.acknowledgeOutbound("client", 12);

        handler.retransmit(channel.pipeline().context(Qos2Handler.class), "client");

        MqttMessage resent = channel.readOutbound();
        assertThat(resent.fixedHeader().messageType()).isEqualTo(MqttMessageType.PUBREL);
        assertThat(((MqttMessageIdVariableHeader) resent.variableHeader()).messageId()).isEqualTo(12);
        assertThat(session.inFlightCount()).isEqualTo(1);
        ReferenceCountUtil.release(resent);
    }

    @Test
    void retransmitsNothingWithoutPendingState() {
        handler.retransmit(channel.pipeline().context(Qos2Handler.class), "client");

        Object outbound = channel.readOutbound();
        assertThat(outbound).isNull();
    }

    @Test
    void retransmissionKeepsPayloadForRepeatedReconnects() {
        store.trackOutbound("client", 13,
                new Qos2Record.OutboundMessage("test/a", "payload".getBytes(StandardCharsets.UTF_8), false));
        ChannelHandlerContext ctx = channel.pipeline().context(Qos2Handler.class);

        handler.retransmit(ctx, "client");
        MqttPublishMessage first = channel.readOutbound();
        ReferenceCountUtil.release(first);

        handler.retransmit(ctx, "client");
        MqttPublishMessage second = channel.readOutbound();

        assertThat(second.payload().toString(StandardCharsets.UTF_8)).isEqualTo("payload");
        assertThat(second.fixedHeader().isDup()).isTrue();
        ReferenceCountUtil.release(second);
    }

    @Test
    void retransmissionQueuesWhenReceiveMaximumExhausted() {
        Session limited = saturatedSession("client", 1);
        store.trackOutbound("client", 14,
                new Qos2Record.OutboundMessage("test/a", "payload".getBytes(StandardCharsets.UTF_8), false));

        handler.retransmit(channel.pipeline().context(Qos2Handler.class), "client");

        Object outbound = channel.readOutbound();
        assertThat(outbound).isNull();
        assertThat(limited.pendingCount()).isEqualTo(1);

        channel.writeInbound(pubAck(1));

        MqttPublishMessage queued = channel.readOutbound();
        assertThat(queued.fixedHeader().isDup()).isTrue();
        assertThat(queued.variableHeader().packetId()).isEqualTo(14);
        ReferenceCountUtil.release(queued);
    }

    @Test
    void retransmissionWithoutSessionDoesNotFail() {
        Qos2Handler standalone = newHandler(new InMemoryWal());
        EmbeddedChannel anonymous = new EmbeddedChannel(standalone);
        store.trackOutbound(anonymous.id().asLongText(), 15,
                new Qos2Record.OutboundMessage("test/a", "payload".getBytes(StandardCharsets.UTF_8), false));
        try {
            standalone.retransmit(anonymous.pipeline().context(Qos2Handler.class), anonymous.id().asLongText());

            MqttPublishMessage resent = anonymous.readOutbound();
            assertThat(resent.variableHeader().packetId()).isEqualTo(15);
            ReferenceCountUtil.release(resent);
        } finally {
            anonymous.finishAndReleaseAll();
        }
    }

    @Test
    void clearRemovesStateForClient() {
        store.registerIncoming("client", 5);
        store.trackOutbound("client", 6,
                new Qos2Record.OutboundMessage("test/a", "payload".getBytes(StandardCharsets.UTF_8), false));

        handler.clear("client");

        assertThat(store.isIncomingPending("client", 5)).isFalse();
        assertThat(store.isOutboundPending("client", 6)).isFalse();
    }

    @Test
    void fallsBackToChannelIdWithoutSession() {
        Qos2Handler standalone = newHandler(new InMemoryWal());
        EmbeddedChannel anonymous = new EmbeddedChannel(standalone);
        try {
            store.registerIncoming(anonymous.id().asLongText(), 1);
            assertThat(store.isIncomingPending(anonymous.id().asLongText(), 1)).isTrue();
        } finally {
            anonymous.finishAndReleaseAll();
        }
    }

    @Test
    void passesThroughNonMqttMessage() {
        channel.writeInbound("payload");

        Object inbound = channel.readInbound();
        assertThat(inbound).isEqualTo("payload");
    }

    @Test
    void passesThroughMqttMessageWithoutFixedHeader() {
        MqttMessage message = new MqttMessage(null);

        channel.writeInbound(message);

        MqttMessage inbound = channel.readInbound();
        assertThat(inbound).isSameAs(message);
    }

    @Test
    void passesThroughUnhandledMessageType() {
        MqttMessage ping = new MqttMessage(new MqttFixedHeader(MqttMessageType.PINGREQ, false,
                MqttQoS.AT_MOST_ONCE, false, 0));

        channel.writeInbound(ping);

        MqttMessage inbound = channel.readInbound();
        assertThat(inbound).isSameAs(ping);
    }

}
