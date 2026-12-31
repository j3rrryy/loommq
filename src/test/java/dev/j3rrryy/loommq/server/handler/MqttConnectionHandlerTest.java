package dev.j3rrryy.loommq.server.handler;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import dev.j3rrryy.loommq.auth.AuthenticationHandler;
import dev.j3rrryy.loommq.auth.Permission;
import dev.j3rrryy.loommq.auth.User;
import dev.j3rrryy.loommq.broker.retained.RetainedDelivery;
import dev.j3rrryy.loommq.broker.routing.SubscriptionRegistry;
import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.broker.session.SessionRegistry;
import dev.j3rrryy.loommq.broker.session.WillMessage;
import dev.j3rrryy.loommq.server.pipeline.IngressPipeline;
import dev.j3rrryy.loommq.server.pipeline.IngressProcessor;
import dev.j3rrryy.loommq.server.pipeline.InlineIngressPipeline;
import dev.j3rrryy.loommq.support.InMemoryWal;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class MqttConnectionHandlerTest {

    private SimpleMeterRegistry registry;
    private InMemoryWal wal;
    private Qos2StateStore store;
    private SubscriptionRegistry subscriptions;
    private SessionRegistry sessions;
    private Session session;
    private AtomicInteger activeConnections;
    private EmbeddedChannel channel;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        wal = new InMemoryWal();
        store = new Qos2StateStore(wal);
        subscriptions = new SubscriptionRegistry(registry);
        sessions = new SessionRegistry(registry);
        activeConnections = new AtomicInteger();
        session = new Session("client", 0, 10);
        sessions.put(session);
        User user = new User("user", "hash", List.of(new Permission(Permission.Action.ALL, "#")));
        channel = newChannel();
        channel.attr(AuthenticationHandler.USER_KEY).set(user);
        channel.attr(AuthenticationHandler.SESSION_KEY).set(session);
        session.attach(channel);
    }

    @AfterEach
    void tearDown() {
        channel.finishAndReleaseAll();
        registry.close();
    }

    @Test
    void respondsToPingRequest() {
        channel.writeInbound(new MqttMessage(new MqttFixedHeader(MqttMessageType.PINGREQ, false,
                MqttQoS.AT_MOST_ONCE, false, 0)));

        MqttMessage response = channel.readOutbound();
        assertThat(response.fixedHeader().messageType()).isEqualTo(MqttMessageType.PINGRESP);
    }

    @Test
    void disconnectReleasesWillWithoutPublishing() {
        ByteBuf payload = Unpooled.copiedBuffer("bye", StandardCharsets.UTF_8);
        channel.attr(WillMessage.WILL_KEY).set(new WillMessage("will/topic", payload, 0, false));

        channel.writeInbound(new MqttMessage(new MqttFixedHeader(MqttMessageType.DISCONNECT, false,
                MqttQoS.AT_MOST_ONCE, false, 0)));

        assertThat(channel.isOpen()).isFalse();
        assertThat(payload.refCnt()).isZero();
        assertThat(wal.nextOffset()).isZero();
    }

    @Test
    void publishesWillOnChannelInactive() {
        EmbeddedChannel subscriber = new EmbeddedChannel();
        subscriptions.subscribe(subscriber, "will/#", 0, null);
        ByteBuf payload = Unpooled.copiedBuffer("bye", StandardCharsets.UTF_8);
        channel.attr(WillMessage.WILL_KEY).set(new WillMessage("will/topic", payload, 0, false));

        var _ = channel.close();

        MqttPublishMessage published = subscriber.readOutbound();
        assertThat(published.payload().toString(StandardCharsets.UTF_8)).isEqualTo("bye");
        assertThat(wal.nextOffset()).isEqualTo(1);
        ReferenceCountUtil.release(published);
        assertThat(payload.refCnt()).isZero();
        subscriber.finishAndReleaseAll();
    }

    @Test
    void storesRetainedWill() {
        ByteBuf payload = Unpooled.copiedBuffer("bye", StandardCharsets.UTF_8);
        channel.attr(WillMessage.WILL_KEY).set(new WillMessage("will/topic", payload, 0, true));

        var _ = channel.close();

        List<RetainedDelivery> retained = subscriptions.findRetained("will/topic");
        assertThat(retained).hasSize(1);
        assertThat(retained.getFirst().message().payload().toString(StandardCharsets.UTF_8))
                .isEqualTo("bye");
        retained.getFirst().message().release();
    }

    @Test
    void rejectsUnauthorizedWill() {
        channel.attr(AuthenticationHandler.USER_KEY).set(new User("user", "hash",
                List.of(new Permission(Permission.Action.PUBLISH, "other/#"))));
        EmbeddedChannel subscriber = new EmbeddedChannel();
        subscriptions.subscribe(subscriber, "will/#", 0, null);
        ByteBuf payload = Unpooled.copiedBuffer("bye", StandardCharsets.UTF_8);
        channel.attr(WillMessage.WILL_KEY).set(new WillMessage("will/topic", payload, 0, false));

        var _ = channel.close();

        Object published = subscriber.readOutbound();
        assertThat(published).isNull();
        assertThat(payload.refCnt()).isZero();
        assertThat(wal.nextOffset()).isZero();
        subscriber.finishAndReleaseAll();
    }

    @Test
    void tracksQos2WillOutboundState() {
        Session subscriberSession = new Session("subscriber", 0, 10);
        EmbeddedChannel subscriber = new EmbeddedChannel();
        subscriber.attr(AuthenticationHandler.SESSION_KEY).set(subscriberSession);
        subscriptions.subscribe(subscriber, "will/#", 2, null);
        ByteBuf payload = Unpooled.copiedBuffer("bye", StandardCharsets.UTF_8);
        channel.attr(WillMessage.WILL_KEY).set(new WillMessage("will/topic", payload, 2, false));

        var _ = channel.close();

        MqttPublishMessage published = subscriber.readOutbound();
        int packetId = published.variableHeader().packetId();
        assertThat(published.fixedHeader().qosLevel()).isEqualTo(MqttQoS.EXACTLY_ONCE);
        assertThat(store.isAwaitingPubRec("subscriber", packetId)).isTrue();
        assertThat(subscriberSession.inFlightCount()).isEqualTo(1);
        ReferenceCountUtil.release(published);
        subscriber.finishAndReleaseAll();
    }

    @Test
    void removesSessionWithZeroExpiryOnDisconnect() {
        var _ = channel.close();

        assertThat(sessions.get("client")).isNull();
    }

    @Test
    void clearsInboundQos2StateOnDisconnect() {
        store.registerIncoming("client", 5);

        var _ = channel.close();

        assertThat(store.isIncomingPending("client", 5)).isFalse();
    }

    @Test
    void takenOverConnectionLeavesSessionAndInboundStateAlone() {
        store.registerIncoming("client", 5);
        EmbeddedChannel replacement = newChannel();
        replacement.attr(AuthenticationHandler.USER_KEY).set(channel.attr(AuthenticationHandler.USER_KEY).get());
        replacement.attr(AuthenticationHandler.SESSION_KEY).set(session);
        session.attach(replacement);
        channel.attr(AuthenticationHandler.SESSION_KEY).getAndSet(null);

        var _ = channel.close();

        assertThat(sessions.get("client")).isSameAs(session);
        assertThat(store.isIncomingPending("client", 5)).isTrue();
    }

    @Test
    void closesConnectionOnRepeatedConnect() {
        channel.writeInbound(MqttMessageBuilders.connect()
                .protocolVersion(MqttVersion.MQTT_5)
                .clientId("client")
                .cleanSession(true)
                .build());

        MqttMessage disconnect = channel.readOutbound();
        assertThat(disconnect.fixedHeader().messageType()).isEqualTo(MqttMessageType.DISCONNECT);
        assertThat(((MqttReasonCodeAndPropertiesVariableHeader) disconnect.variableHeader()).reasonCode())
                .isEqualTo(MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue());
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void forwardsNonIdleUserEvents() {
        Object event = new Object();
        List<Object> received = new ArrayList<>();
        channel.pipeline().addLast(new ChannelInboundHandlerAdapter() {
            @Override
            public void userEventTriggered(ChannelHandlerContext ctx, Object evt) {
                received.add(evt);
            }
        });

        channel.pipeline().fireUserEventTriggered(event);

        assertThat(received).containsExactly(event);
    }

    @Test
    void keepsSessionWithPositiveExpiryOnDisconnect() {
        Session persistent = new Session("client", 60, 10);
        sessions.put(persistent);
        channel.attr(AuthenticationHandler.SESSION_KEY).set(persistent);
        persistent.attach(channel);

        var _ = channel.close();

        assertThat(sessions.get("client")).isSameAs(persistent);
    }

    @Test
    void closesOnIdleEvent() {
        channel.pipeline().fireUserEventTriggered(IdleStateEvent.ALL_IDLE_STATE_EVENT);

        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void closesOnException() {
        channel.pipeline().fireExceptionCaught(new IllegalStateException("boom"));

        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void updatesConnectionMetrics() {
        assertThat(activeConnections.get()).isEqualTo(1);
        assertThat(registry.counter("loommq.connections.total").count()).isEqualTo(1.0);

        var _ = channel.close();

        assertThat(activeConnections.get()).isZero();
    }

    @Test
    void ignoresUnhandledMessageType() {
        MqttMessage unhandled = new MqttMessage(new MqttFixedHeader(MqttMessageType.PUBACK, false,
                MqttQoS.AT_MOST_ONCE, false, 0));

        channel.writeInbound(unhandled);

        Object inbound = channel.readInbound();
        assertThat(inbound).isNull();
    }

    private EmbeddedChannel newChannel() {
        MessageDelivery delivery = new MessageDelivery(store, registry);
        IngressProcessor processor = new IngressProcessor(subscriptions, store, wal, delivery, registry);
        IngressPipeline pipeline = new InlineIngressPipeline(processor);
        return new EmbeddedChannel(new MqttConnectionHandler(subscriptions, sessions, pipeline,
                registry, activeConnections));
    }

}
