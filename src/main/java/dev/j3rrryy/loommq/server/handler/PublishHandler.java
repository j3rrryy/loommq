package dev.j3rrryy.loommq.server.handler;

import dev.j3rrryy.loommq.auth.AuthenticationHandler;
import dev.j3rrryy.loommq.auth.User;
import dev.j3rrryy.loommq.broker.topic.TopicValidator;
import dev.j3rrryy.loommq.server.NetworkUtils;
import dev.j3rrryy.loommq.server.pipeline.IngressEvent;
import dev.j3rrryy.loommq.server.pipeline.IngressPipeline;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.netty.buffer.ByteBufUtil;
import io.netty.channel.Channel;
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

    private final IngressPipeline pipeline;
    private final Counter droppedInvalidTopicCounter;
    private final Counter droppedUnauthorizedCounter;
    private final Counter droppedPipelineFullCounter;

    public PublishHandler(IngressPipeline pipeline, MeterRegistry meterRegistry) {
        this.pipeline = pipeline;
        this.droppedInvalidTopicCounter = Counter.builder("loommq.messages.dropped")
                .tag("reason", "invalid_topic")
                .register(meterRegistry);
        this.droppedUnauthorizedCounter = Counter.builder("loommq.messages.dropped")
                .tag("reason", "unauthorized")
                .register(meterRegistry);
        this.droppedPipelineFullCounter = Counter.builder("loommq.messages.dropped")
                .tag("reason", "pipeline_full")
                .register(meterRegistry);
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

        byte[] payloadBytes = ByteBufUtil.getBytes(msg.payload());
        Channel channel = ctx.channel();
        String clientId = Qos2Handler.clientId(channel);
        long expiryTime = getExpiryTime(msg);
        boolean accepted = pipeline.submit(IngressEvent.Kind.PUBLISH, channel, clientId, topic, payloadBytes,
                qos, packetId, msg.fixedHeader().isRetain(), expiryTime, (byte) 0);
        if (!accepted) {
            droppedPipelineFullCounter.increment();
            sendError(ctx, qos, packetId, MqttReasonCodes.PubAck.QUOTA_EXCEEDED.byteValue());
        }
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
