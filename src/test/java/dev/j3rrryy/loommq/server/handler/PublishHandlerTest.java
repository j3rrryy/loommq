package dev.j3rrryy.loommq.server.handler;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.List;

import dev.j3rrryy.loommq.auth.AuthenticationHandler;
import dev.j3rrryy.loommq.auth.Permission;
import dev.j3rrryy.loommq.auth.User;
import dev.j3rrryy.loommq.broker.retained.RetainedDelivery;
import dev.j3rrryy.loommq.broker.routing.SubscriptionRegistry;
import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.server.pipeline.IngressPipeline;
import dev.j3rrryy.loommq.server.pipeline.IngressProcessor;
import dev.j3rrryy.loommq.server.pipeline.InlineIngressPipeline;
import dev.j3rrryy.loommq.support.InMemoryWal;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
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
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PublishHandlerTest {

    private SimpleMeterRegistry registry;
    private InMemoryWal wal;
    private Qos2StateStore store;
    private SubscriptionRegistry subscriptions;
    private Session subscriberSession;
    private EmbeddedChannel publisher;
    private EmbeddedChannel subscriber;

    private static MqttPublishMessage publish(String topic, MqttQoS qos, int packetId, String payload) {
        ByteBuf source = Unpooled.copiedBuffer(payload, StandardCharsets.UTF_8);
        try {
            return MqttMessageBuilders.publish()
                    .topicName(topic)
                    .qos(qos)
                    .messageId(packetId)
                    .payload(source)
                    .build();
        } finally {
            source.release();
        }
    }

    private static MqttPublishMessage publishRetained(String topic, String payload, int expiry) {
        ByteBuf source = Unpooled.copiedBuffer(payload, StandardCharsets.UTF_8);
        MqttProperties properties = new MqttProperties();
        if (expiry > 0) {
            properties.add(new MqttProperties.IntegerProperty(MqttProperties.PUBLICATION_EXPIRY_INTERVAL,
                    expiry));
        }
        try {
            return MqttMessageBuilders.publish()
                    .topicName(topic)
                    .qos(MqttQoS.AT_MOST_ONCE)
                    .retained(true)
                    .payload(source)
                    .properties(properties)
                    .build();
        } finally {
            source.release();
        }
    }

    private static MqttMessage pubRel(int packetId) {
        return MqttMessageFactory.newMessage(
                new MqttFixedHeader(MqttMessageType.PUBREL, false, MqttQoS.AT_LEAST_ONCE, false, 2),
                MqttMessageIdVariableHeader.from(packetId),
                null);
    }

    private static MqttMessage pubRecMessage(int packetId) {
        return MqttMessageFactory.newMessage(
                new MqttFixedHeader(MqttMessageType.PUBREC, false, MqttQoS.AT_MOST_ONCE, false, 2),
                MqttMessageIdVariableHeader.from(packetId),
                null);
    }

    private static MqttMessage pubAck(int packetId) {
        return MqttMessageBuilders.pubAck().packetId(packetId).build();
    }

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        wal = new InMemoryWal();
        store = new Qos2StateStore(wal);
        subscriptions = new SubscriptionRegistry(registry);
        Session publisherSession = new Session("publisher", 0, 10);
        subscriberSession = new Session("subscriber", 0, 10);
        User user = new User("user", "hash", List.of(new Permission(Permission.Action.ALL, "#")));
        MessageDelivery delivery = new MessageDelivery(store, registry);
        IngressProcessor processor = new IngressProcessor(subscriptions, store, wal, delivery, registry);
        IngressPipeline pipeline = new InlineIngressPipeline(processor);
        publisher = new EmbeddedChannel(new Qos2Handler(store, pipeline, registry),
                new PublishHandler(pipeline, registry));
        subscriber = new EmbeddedChannel(new Qos2Handler(store, pipeline, registry));
        publisher.attr(AuthenticationHandler.USER_KEY).set(user);
        publisher.attr(AuthenticationHandler.SESSION_KEY).set(publisherSession);
        subscriber.attr(AuthenticationHandler.SESSION_KEY).set(subscriberSession);
    }

    @AfterEach
    void tearDown() {
        publisher.finishAndReleaseAll();
        subscriber.finishAndReleaseAll();
        registry.close();
    }

    @Test
    void qos0PublishStoresMessageAndDelivers() {
        subscriptions.subscribe(subscriber, "test/#", 0, null);

        publisher.writeInbound(publish("test/a", MqttQoS.AT_MOST_ONCE, 0, "hello"));

        MqttMessage delivered = subscriber.readOutbound();
        assertThat(delivered).isInstanceOf(MqttPublishMessage.class);
        assertThat(((MqttPublishMessage) delivered).payload().toString(StandardCharsets.UTF_8))
                .isEqualTo("hello");
        assertThat(wal.nextOffset()).isEqualTo(1);
        Object noAck = publisher.readOutbound();
        assertThat(noAck).isNull();
        assertThat(registry.counter("loommq.messages.publish").count()).isEqualTo(1.0);
        ReferenceCountUtil.release(delivered);
    }

    @Test
    void qos1PublishSendsPubAckAndDelivers() {
        subscriptions.subscribe(subscriber, "test/#", 1, null);

        publisher.writeInbound(publish("test/a", MqttQoS.AT_LEAST_ONCE, 7, "hello"));

        MqttMessage pubAck = publisher.readOutbound();
        assertThat(pubAck.fixedHeader().messageType()).isEqualTo(MqttMessageType.PUBACK);
        assertThat(((MqttMessageIdVariableHeader) pubAck.variableHeader()).messageId()).isEqualTo(7);
        MqttMessage delivered = subscriber.readOutbound();
        assertThat(delivered.fixedHeader().qosLevel()).isEqualTo(MqttQoS.AT_LEAST_ONCE);
        assertThat(subscriberSession.inFlightCount()).isEqualTo(1);
        ReferenceCountUtil.release(pubAck);
        ReferenceCountUtil.release(delivered);
    }

    @Test
    void qos2PublishPersistsStateAndCompletesInboundCycle() {
        publisher.writeInbound(publish("test/a", MqttQoS.EXACTLY_ONCE, 3, "hello"));

        MqttMessage pubRec = publisher.readOutbound();
        assertThat(pubRec.fixedHeader().messageType()).isEqualTo(MqttMessageType.PUBREC);
        assertThat(store.isIncomingPending("publisher", 3)).isTrue();
        assertThat(wal.nextOffset()).isEqualTo(2);

        publisher.writeInbound(pubRel(3));

        MqttMessage pubComp = publisher.readOutbound();
        assertThat(pubComp.fixedHeader().messageType()).isEqualTo(MqttMessageType.PUBCOMP);
        assertThat(store.isIncomingPending("publisher", 3)).isFalse();
        ReferenceCountUtil.release(pubRec);
        ReferenceCountUtil.release(pubComp);
    }

    @Test
    void duplicateQos2PublishDoesNotAppendAgain() {
        publisher.writeInbound(publish("test/a", MqttQoS.EXACTLY_ONCE, 3, "hello"));
        MqttMessage firstPubRec = publisher.readOutbound();
        long records = wal.nextOffset();

        publisher.writeInbound(publish("test/a", MqttQoS.EXACTLY_ONCE, 3, "hello"));

        MqttMessage secondPubRec = publisher.readOutbound();
        assertThat(secondPubRec.fixedHeader().messageType()).isEqualTo(MqttMessageType.PUBREC);
        assertThat(wal.nextOffset()).isEqualTo(records);
        ReferenceCountUtil.release(firstPubRec);
        ReferenceCountUtil.release(secondPubRec);
    }

    @Test
    void qos2PublishToSubscriberTracksOutboundState() {
        subscriptions.subscribe(subscriber, "test/#", 2, null);

        publisher.writeInbound(publish("test/a", MqttQoS.EXACTLY_ONCE, 3, "hello"));

        MqttMessage pubRec = publisher.readOutbound();
        MqttPublishMessage delivered = subscriber.readOutbound();
        int packetId = delivered.variableHeader().packetId();
        assertThat(delivered.fixedHeader().qosLevel()).isEqualTo(MqttQoS.EXACTLY_ONCE);
        assertThat(store.isAwaitingPubRec("subscriber", packetId)).isTrue();
        assertThat(subscriberSession.inFlightCount()).isEqualTo(1);
        List<Qos2StateStore.PendingOutbound> pending = store.pendingOutbound("subscriber");
        assertThat(pending).hasSize(1);
        assertThat(pending.getFirst().topic()).isEqualTo("test/a");
        assertThat(pending.getFirst().payload()).isEqualTo("hello".getBytes(StandardCharsets.UTF_8));
        ReferenceCountUtil.release(pubRec);
        ReferenceCountUtil.release(delivered);
    }

    @Test
    void subscriberPubRelMovesOutboundToAwaitingPubCompAndDropsPayload() {
        subscriptions.subscribe(subscriber, "test/#", 2, null);

        publisher.writeInbound(publish("test/a", MqttQoS.EXACTLY_ONCE, 3, "hello"));

        MqttMessage pubRec = publisher.readOutbound();
        MqttPublishMessage delivered = subscriber.readOutbound();
        int packetId = delivered.variableHeader().packetId();

        subscriber.writeInbound(pubRecMessage(packetId));

        MqttMessage pubRel = subscriber.readOutbound();
        assertThat(pubRel.fixedHeader().messageType()).isEqualTo(MqttMessageType.PUBREL);
        assertThat(store.isAwaitingPubComp("subscriber", packetId)).isTrue();
        assertThat(store.pendingOutbound("subscriber").getFirst().payload()).isNull();
        ReferenceCountUtil.release(pubRec);
        ReferenceCountUtil.release(delivered);
        ReferenceCountUtil.release(pubRel);
    }

    @Test
    void invalidTopicIsRejected() {
        publisher.writeInbound(publish("test/#", MqttQoS.AT_LEAST_ONCE, 5, "hello"));

        MqttMessage pubAck = publisher.readOutbound();
        assertThat(pubAck.fixedHeader().messageType()).isEqualTo(MqttMessageType.PUBACK);
        MqttPubReplyMessageVariableHeader header = (MqttPubReplyMessageVariableHeader) pubAck.variableHeader();
        assertThat(header.reasonCode()).isEqualTo(MqttReasonCodes.PubAck.TOPIC_NAME_INVALID.byteValue());
        assertThat(wal.nextOffset()).isZero();
        ReferenceCountUtil.release(pubAck);
    }

    @Test
    void unauthorizedPublishIsRejected() {
        publisher.attr(AuthenticationHandler.USER_KEY).set(new User("user", "hash",
                List.of(new Permission(Permission.Action.PUBLISH, "other/#"))));

        publisher.writeInbound(publish("test/a", MqttQoS.AT_LEAST_ONCE, 5, "hello"));

        MqttMessage pubAck = publisher.readOutbound();
        MqttPubReplyMessageVariableHeader header = (MqttPubReplyMessageVariableHeader) pubAck.variableHeader();
        assertThat(header.reasonCode()).isEqualTo(MqttReasonCodes.PubAck.NOT_AUTHORIZED.byteValue());
        assertThat(wal.nextOffset()).isZero();
        ReferenceCountUtil.release(pubAck);
    }

    @Test
    void qos2InvalidTopicIsRejectedWithPubRec() {
        publisher.writeInbound(publish("test/#", MqttQoS.EXACTLY_ONCE, 5, "hello"));

        MqttMessage pubRec = publisher.readOutbound();
        assertThat(pubRec.fixedHeader().messageType()).isEqualTo(MqttMessageType.PUBREC);
        MqttPubReplyMessageVariableHeader header = (MqttPubReplyMessageVariableHeader) pubRec.variableHeader();
        assertThat(header.reasonCode()).isEqualTo(MqttReasonCodes.PubAck.TOPIC_NAME_INVALID.byteValue());
        ReferenceCountUtil.release(pubRec);
    }

    @Test
    void retainedMessageIsStoredAndCleared() {
        publisher.writeInbound(publishRetained("test/a", "retained", 0));

        List<RetainedDelivery> retained = subscriptions.findRetained("test/a");
        assertThat(retained).hasSize(1);
        assertThat(retained.getFirst().message().payload().toString(StandardCharsets.UTF_8))
                .isEqualTo("retained");
        retained.getFirst().message().release();

        publisher.writeInbound(publishRetained("test/a", "", 0));

        assertThat(subscriptions.findRetained("test/a")).isEmpty();
    }

    @Test
    void retainedMessageExpiryIsStored() {
        publisher.writeInbound(publishRetained("test/a", "retained", 60));

        List<RetainedDelivery> retained = subscriptions.findRetained("test/a");
        assertThat(retained).hasSize(1);
        assertThat(retained.getFirst().message().expiresAt()).isGreaterThan(System.currentTimeMillis());
        retained.getFirst().message().release();
    }

    @Test
    void backpressureQueuesMessageAndFlushesOnAck() {
        Session limited = new Session("subscriber", 0, 1);
        subscriber.attr(AuthenticationHandler.SESSION_KEY).set(limited);
        subscriptions.subscribe(subscriber, "test/#", 1, null);

        publisher.writeInbound(publish("test/a", MqttQoS.AT_LEAST_ONCE, 1, "first"));
        publisher.writeInbound(publish("test/a", MqttQoS.AT_LEAST_ONCE, 2, "second"));

        MqttPublishMessage first = subscriber.readOutbound();
        assertThat(first.payload().toString(StandardCharsets.UTF_8)).isEqualTo("first");
        Object queued = subscriber.readOutbound();
        assertThat(queued).isNull();
        assertThat(limited.inFlightCount()).isEqualTo(1);
        assertThat(limited.pendingCount()).isEqualTo(1);
        assertThat(registry.counter("loommq.backpressure.events").count()).isEqualTo(1.0);

        subscriber.writeInbound(pubAck(first.variableHeader().packetId()));

        MqttPublishMessage second = subscriber.readOutbound();
        assertThat(second.payload().toString(StandardCharsets.UTF_8)).isEqualTo("second");
        assertThat(second.variableHeader().packetId()).isNotEqualTo(first.variableHeader().packetId());
        assertThat(limited.inFlightCount()).isEqualTo(1);
        assertThat(limited.pendingCount()).isZero();
        ReferenceCountUtil.release(first);
        ReferenceCountUtil.release(second);
    }

    @Test
    void dropsMessageWhenPendingQueueIsFull() {
        Session limited = new Session("subscriber", 0, 1);
        subscriber.attr(AuthenticationHandler.SESSION_KEY).set(limited);
        subscriptions.subscribe(subscriber, "test/#", 1, null);
        limited.acquireInFlightSlot();
        for (int i = 0; i < Session.MAX_PENDING_MESSAGES; i++) {
            publisher.writeInbound(publish("test/a", MqttQoS.AT_LEAST_ONCE, i + 1, "queued"));
        }

        publisher.writeInbound(publish("test/a", MqttQoS.AT_LEAST_ONCE, 1, "overflow"));

        assertThat(registry.counter("loommq.messages.dropped", "reason", "backpressure").count())
                .isEqualTo(1.0);
        assertThat(limited.pendingCount()).isEqualTo(Session.MAX_PENDING_MESSAGES);
    }

    @Test
    void forwardsRetainedPublishWithoutRetainFlag() {
        subscriptions.subscribe(subscriber, "test/#", 0, null);

        publisher.writeInbound(publishRetained("test/a", "retained", 0));

        MqttPublishMessage delivered = subscriber.readOutbound();
        assertThat(delivered.fixedHeader().isRetain()).isFalse();
        ReferenceCountUtil.release(delivered);
    }

    @Test
    void deliveryQosIsMinimumOfPublishAndSubscription() {
        subscriptions.subscribe(subscriber, "test/#", 1, null);

        publisher.writeInbound(publish("test/a", MqttQoS.EXACTLY_ONCE, 3, "hello"));

        MqttMessage pubRec = publisher.readOutbound();
        MqttMessage delivered = subscriber.readOutbound();
        assertThat(delivered.fixedHeader().qosLevel()).isEqualTo(MqttQoS.AT_LEAST_ONCE);
        ReferenceCountUtil.release(pubRec);
        ReferenceCountUtil.release(delivered);
    }

    @Test
    void qos2DeliveryWithoutSessionStillTracksState() {
        EmbeddedChannel anonymous = new EmbeddedChannel();
        subscriptions.subscribe(anonymous, "test/#", 2, null);

        publisher.writeInbound(publish("test/a", MqttQoS.EXACTLY_ONCE, 3, "hello"));

        MqttMessage pubRec = publisher.readOutbound();
        MqttPublishMessage delivered = anonymous.readOutbound();
        assertThat(delivered).isNotNull();
        assertThat(store.isAwaitingPubRec(anonymous.id().asLongText(), delivered.variableHeader().packetId()))
                .isTrue();
        ReferenceCountUtil.release(pubRec);
        ReferenceCountUtil.release(delivered);
        anonymous.finishAndReleaseAll();
    }

}
