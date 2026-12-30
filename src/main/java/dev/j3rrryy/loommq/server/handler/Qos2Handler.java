package dev.j3rrryy.loommq.server.handler;

import dev.j3rrryy.loommq.auth.AuthenticationHandler;
import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.broker.wal.Qos2Record;
import dev.j3rrryy.loommq.server.NetworkUtils;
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

    private static final int ERROR_REASON_CODE = 0x80;

    private final Qos2StateStore store;

    public Qos2Handler(Qos2StateStore store) {
        this.store = store;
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

    private static MqttMessage pubComp(int packetId) {
        return MqttMessageFactory.newMessage(
                new MqttFixedHeader(MqttMessageType.PUBCOMP, false, MqttQoS.AT_MOST_ONCE, false, 2),
                MqttMessageIdVariableHeader.from(packetId),
                null
        );
    }

    private static boolean isRejected(MqttMessage msg) {
        return msg.variableHeader() instanceof MqttPubReplyMessageVariableHeader header
                && (header.reasonCode() & 0xFF) >= ERROR_REASON_CODE;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        if (!(msg instanceof MqttMessage mqttMsg) || mqttMsg.fixedHeader() == null) {
            ctx.fireChannelRead(msg);
            return;
        }

        switch (mqttMsg.fixedHeader().messageType()) {
            case PUBACK -> {
                onPubAck(ctx);
                ReferenceCountUtil.release(msg);
            }
            case PUBCOMP -> {
                onPubComp(ctx, mqttMsg);
                ReferenceCountUtil.release(msg);
            }
            case PUBREC -> {
                onPubRec(ctx, mqttMsg);
                ReferenceCountUtil.release(msg);
            }
            case PUBREL -> {
                onPubRel(ctx, mqttMsg);
                ReferenceCountUtil.release(msg);
            }
            default -> ctx.fireChannelRead(msg);
        }
    }

    private void onPubAck(ChannelHandlerContext ctx) {
        Session session = ctx.channel().attr(AuthenticationHandler.SESSION_KEY).get();
        if (session != null) {
            flushPending(ctx, session);
        }
    }

    private void onPubComp(ChannelHandlerContext ctx, MqttMessage msg) {
        int packetId = ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId();
        if (store.completeOutbound(clientId(ctx.channel()), packetId)) {
            onPubAck(ctx);
        }
    }

    private void onPubRec(ChannelHandlerContext ctx, MqttMessage msg) {
        int packetId = ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId();
        String clientId = clientId(ctx.channel());
        if (isRejected(msg)) {
            store.completeOutbound(clientId, packetId);
            onPubAck(ctx);
            return;
        }
        store.acknowledgeOutbound(clientId, packetId);
        var _ = ctx.writeAndFlush(pubRel(packetId));
    }

    private void onPubRel(ChannelHandlerContext ctx, MqttMessage msg) {
        int packetId = ((MqttMessageIdVariableHeader) msg.variableHeader()).messageId();
        store.completeIncoming(clientId(ctx.channel()), packetId);
        var _ = ctx.writeAndFlush(pubComp(packetId));
    }

    private void flushPending(ChannelHandlerContext ctx, Session session) {
        boolean hadPending = session.pendingCount() > 0;
        for (MqttPublishMessage message : session.releaseInFlightSlot()) {
            var _ = ctx.writeAndFlush(message);
        }
        if (hadPending && session.pendingCount() == 0) {
            log.info("Backpressure resolved for client {}", NetworkUtils.remoteAddress(ctx.channel()));
        }
    }

    public boolean isIncomingDuplicate(Channel channel, int packetId) {
        return store.isIncomingPending(clientId(channel), packetId);
    }

    public void registerIncoming(Channel channel, int packetId) {
        store.registerIncoming(clientId(channel), packetId);
    }

    public void clear(String clientId) {
        store.clear(clientId);
    }

    public void clearIncoming(String clientId) {
        store.clearIncoming(clientId);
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
