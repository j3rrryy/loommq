package dev.j3rrryy.loommq.server.handler;

import dev.j3rrryy.loommq.auth.AuthenticationHandler;
import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.broker.wal.Qos2Record;
import dev.j3rrryy.loommq.server.pipeline.IngressEvent;
import dev.j3rrryy.loommq.server.pipeline.IngressPipeline;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageFactory;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPubReplyMessageVariableHeader;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.util.ReferenceCountUtil;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public final class Qos2Handler extends ChannelInboundHandlerAdapter {

    private final Qos2StateStore store;
    private final IngressPipeline pipeline;
    private final Counter droppedIngressFullCounter;

    public Qos2Handler(Qos2StateStore store, IngressPipeline pipeline, MeterRegistry meterRegistry) {
        this.store = store;
        this.pipeline = pipeline;
        this.droppedIngressFullCounter = Counter.builder("loommq.messages.dropped")
                .tag("reason", "ingress_full")
                .register(meterRegistry);
    }

    static String clientId(Channel channel) {
        Session session = channel.attr(AuthenticationHandler.SESSION_KEY).get();
        return session != null ? session.clientId() : channel.id().asLongText();
    }

    private static MqttPublishMessage duplicatePublish(Qos2StateStore.PendingOutbound pending) {
        MqttFixedHeader header = new MqttFixedHeader(MqttMessageType.PUBLISH, true, MqttQoS.EXACTLY_ONCE,
                pending.retain(), 0);
        return new MqttPublishMessage(header,
                new MqttPublishVariableHeader(pending.topic(), pending.packetId(), MqttProperties.NO_PROPERTIES),
                Unpooled.wrappedBuffer(pending.payload()));
    }

    private static MqttMessage pubRel(int packetId) {
        return MqttMessageFactory.newMessage(
                new MqttFixedHeader(MqttMessageType.PUBREL, false, MqttQoS.AT_LEAST_ONCE, false, 2),
                MqttMessageIdVariableHeader.from(packetId),
                null
        );
    }

    private static IngressEvent.Kind ackKind(MqttMessageType type) {
        return switch (type) {
            case PUBACK -> IngressEvent.Kind.PUBACK;
            case PUBREC -> IngressEvent.Kind.PUBREC;
            case PUBREL -> IngressEvent.Kind.PUBREL;
            case PUBCOMP -> IngressEvent.Kind.PUBCOMP;
            default -> null;
        };
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        if (!(msg instanceof MqttMessage mqttMsg) || mqttMsg.fixedHeader() == null) {
            ctx.fireChannelRead(msg);
            return;
        }

        IngressEvent.Kind kind = ackKind(mqttMsg.fixedHeader().messageType());
        if (kind == null) {
            ctx.fireChannelRead(msg);
            return;
        }

        int packetId = ((MqttMessageIdVariableHeader) mqttMsg.variableHeader()).messageId();
        byte reasonCode = mqttMsg.variableHeader() instanceof MqttPubReplyMessageVariableHeader header
                ? header.reasonCode()
                : (byte) 0;
        String clientId = clientId(ctx.channel());
        if (!pipeline.submit(kind, ctx.channel(), clientId, null, null, 0, packetId, false, 0L, reasonCode)) {
            droppedIngressFullCounter.increment();
            log.warn("Dropped {} for client '{}' packetId {}: ingress pipeline full", kind, clientId, packetId);
        }
        ReferenceCountUtil.release(msg);
    }

    public void clear(String clientId) {
        store.clear(clientId);
    }

    public void retransmit(ChannelHandlerContext ctx, String clientId) {
        Session session = ctx.channel().attr(AuthenticationHandler.SESSION_KEY).get();
        for (Qos2StateStore.PendingOutbound pending : store.pendingOutbound(clientId)) {
            if (pending.phase() != Qos2Record.Phase.OUTBOUND_AWAITING_PUBREC) {
                if (session != null) {
                    session.acquireInFlightSlot();
                }
                var _ = ctx.write(pubRel(pending.packetId()));
                continue;
            }
            MqttPublishMessage publish = duplicatePublish(pending);
            Session.Admission admission = session == null
                    ? Session.Admission.SENT
                    : session.admit(publish);
            if (admission == Session.Admission.DROPPED) {
                publish.release();
            } else if (admission == Session.Admission.SENT) {
                var _ = ctx.write(publish);
            }
        }
        ctx.flush();
    }

}
