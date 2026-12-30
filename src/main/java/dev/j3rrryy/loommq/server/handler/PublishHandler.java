package dev.j3rrryy.loommq.server.handler;

import dev.j3rrryy.loommq.auth.AuthenticationHandler;
import dev.j3rrryy.loommq.auth.User;
import dev.j3rrryy.loommq.broker.retained.RetainedMessage;
import dev.j3rrryy.loommq.broker.routing.Delivery;
import dev.j3rrryy.loommq.broker.routing.SubscriptionRegistry;
import dev.j3rrryy.loommq.broker.topic.TopicValidator;
import dev.j3rrryy.loommq.broker.wal.WalMessage;
import dev.j3rrryy.loommq.server.NetworkUtils;
import dev.j3rrryy.loommq.wal.Wal;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPubReplyMessageVariableHeader;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public final class PublishHandler extends SimpleChannelInboundHandler<MqttPublishMessage> {

    private final SubscriptionRegistry registry;
    private final Qos2StateStore qos2Store;
    private final Wal wal;
    private final MessageDelivery delivery;
    private final Counter publishCounter;
    private final Counter bytesReceivedCounter;
    private final Counter droppedInvalidTopicCounter;
    private final Counter droppedUnauthorizedCounter;
    private final Timer walAppendTimer;

    public PublishHandler(SubscriptionRegistry registry, Qos2StateStore qos2Store, Wal wal,
                          MessageDelivery delivery, MeterRegistry meterRegistry) {
        this.registry = registry;
        this.qos2Store = qos2Store;
        this.wal = wal;
        this.delivery = delivery;
        this.publishCounter = Counter.builder("loommq.messages.publish").register(meterRegistry);
        this.bytesReceivedCounter = Counter.builder("loommq.bytes.received").register(meterRegistry);
        this.droppedInvalidTopicCounter = Counter.builder("loommq.messages.dropped")
                .tag("reason", "invalid_topic")
                .register(meterRegistry);
        this.droppedUnauthorizedCounter = Counter.builder("loommq.messages.dropped")
                .tag("reason", "unauthorized")
                .register(meterRegistry);
        this.walAppendTimer = Timer.builder("loommq.latency.wal_append").register(meterRegistry);
    }

    private static long getExpiryTime(MqttPublishMessage msg) {
        MqttProperties.IntegerProperty prop = (MqttProperties.IntegerProperty)
                msg.variableHeader().properties().getProperty(MqttProperties.PUBLICATION_EXPIRY_INTERVAL);
        return prop == null ? 0 : System.currentTimeMillis() + prop.value() * 1000L;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, MqttPublishMessage msg) {
        User user = ctx.channel().attr(AuthenticationHandler.USER_KEY).get();
        String topic = msg.variableHeader().topicName();
        int qos = msg.fixedHeader().qosLevel().value();
        int packetId = msg.variableHeader().packetId();

        if (!TopicValidator.isValid(topic)) {
            droppedInvalidTopicCounter.increment();
            log.warn("Invalid PUBLISH topic '{}' from {}", topic, NetworkUtils.remoteAddress(ctx.channel()));
            sendError(ctx, qos, packetId, MqttReasonCodes.PubAck.TOPIC_NAME_INVALID.byteValue());
            return;
        }

        if (user == null || !user.canPublish(topic)) {
            droppedUnauthorizedCounter.increment();
            log.warn("User '{}' not authorized to publish to '{}'",
                    user != null ? user.username() : "unknown", topic);
            sendError(ctx, qos, packetId, MqttReasonCodes.PubAck.NOT_AUTHORIZED.byteValue());
            return;
        }

        if (qos == 2 && qos2Store.isIncomingPending(Qos2Handler.clientId(ctx.channel()), packetId)) {
            sendPubRec(ctx, packetId, MqttReasonCodes.PubRec.SUCCESS.byteValue());
            return;
        }

        byte[] payloadBytes = ByteBufUtil.getBytes(msg.payload());
        WalMessage walMessage = new WalMessage(topic, Unpooled.wrappedBuffer(payloadBytes));
        try {
            walAppendTimer.record(() -> wal.append(walMessage.toBytes()));
        } finally {
            walMessage.payload().release();
        }
        publishCounter.increment();
        bytesReceivedCounter.increment(payloadBytes.length);

        if (qos == 2) {
            qos2Store.registerIncoming(Qos2Handler.clientId(ctx.channel()), packetId);
            sendPubRec(ctx, packetId, MqttReasonCodes.PubRec.SUCCESS.byteValue());
        }

        if (msg.fixedHeader().isRetain()) {
            storeRetained(topic, msg);
        }

        for (Delivery target : registry.findTargets(topic, qos)) {
            delivery.deliver(target.channel(), topic, target.qos(), false, msg.payload());
        }

        if (qos == 1) {
            MqttMessage pubAck = MqttMessageBuilders.pubAck()
                    .packetId(packetId)
                    .reasonCode(MqttReasonCodes.PubAck.SUCCESS.byteValue())
                    .build();
            var _ = ctx.writeAndFlush(pubAck);
        }
    }

    private void storeRetained(String topic, MqttPublishMessage msg) {
        if (msg.payload().readableBytes() == 0) {
            registry.clearRetained(topic);
            return;
        }
        registry.storeRetained(topic, new RetainedMessage(msg.payload().retainedDuplicate(),
                msg.fixedHeader().qosLevel().value(), getExpiryTime(msg)));
    }

    private void sendPubRec(ChannelHandlerContext ctx, int packetId, byte reasonCode) {
        MqttMessage pubRec = new MqttMessage(
                new MqttFixedHeader(MqttMessageType.PUBREC, false, MqttQoS.AT_MOST_ONCE, false, 0),
                new MqttPubReplyMessageVariableHeader(packetId, reasonCode, MqttProperties.NO_PROPERTIES)
        );
        var _ = ctx.writeAndFlush(pubRec);
    }

    private void sendError(ChannelHandlerContext ctx, int qos, int packetId, byte reasonCode) {
        if (qos == 1) {
            MqttMessage pubAck = MqttMessageBuilders.pubAck()
                    .packetId(packetId)
                    .reasonCode(reasonCode)
                    .build();
            var _ = ctx.writeAndFlush(pubAck);
        } else if (qos == 2) {
            sendPubRec(ctx, packetId, reasonCode);
        }
    }

}
