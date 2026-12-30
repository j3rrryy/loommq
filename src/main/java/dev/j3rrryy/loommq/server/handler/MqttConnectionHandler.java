package dev.j3rrryy.loommq.server.handler;

import java.util.concurrent.atomic.AtomicInteger;

import dev.j3rrryy.loommq.auth.AuthenticationHandler;
import dev.j3rrryy.loommq.auth.User;
import dev.j3rrryy.loommq.broker.retained.RetainedMessage;
import dev.j3rrryy.loommq.broker.routing.Delivery;
import dev.j3rrryy.loommq.broker.routing.SubscriptionRegistry;
import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.broker.session.SessionRegistry;
import dev.j3rrryy.loommq.broker.session.WillMessage;
import dev.j3rrryy.loommq.broker.topic.TopicValidator;
import dev.j3rrryy.loommq.broker.wal.WalMessage;
import dev.j3rrryy.loommq.server.NetworkUtils;
import dev.j3rrryy.loommq.wal.Wal;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.timeout.IdleStateEvent;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public final class MqttConnectionHandler extends SimpleChannelInboundHandler<MqttMessage> {

    private static final MqttMessage PINGRESP = new MqttMessage(
            new MqttFixedHeader(MqttMessageType.PINGRESP, false, MqttQoS.AT_MOST_ONCE, false, 0));

    private final SubscriptionRegistry registry;
    private final Wal wal;
    private final SessionRegistry sessionRegistry;
    private final Qos2StateStore qos2Store;
    private final MessageDelivery delivery;
    private final AtomicInteger activeConnections;
    private final Counter connectionsTotal;

    public MqttConnectionHandler(SubscriptionRegistry registry, Wal wal, SessionRegistry sessionRegistry,
                                 Qos2StateStore qos2Store, MessageDelivery delivery, MeterRegistry meterRegistry,
                                 AtomicInteger activeConnections) {
        this.registry = registry;
        this.wal = wal;
        this.sessionRegistry = sessionRegistry;
        this.qos2Store = qos2Store;
        this.delivery = delivery;
        this.activeConnections = activeConnections;
        this.connectionsTotal = Counter.builder("loommq.connections.total").register(meterRegistry);
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        activeConnections.incrementAndGet();
        connectionsTotal.increment();
        log.debug("Client connected from {}", NetworkUtils.remoteAddress(ctx.channel()));
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        activeConnections.decrementAndGet();
        log.debug("Client disconnected from {}", NetworkUtils.remoteAddress(ctx.channel()));
        WillMessage will = ctx.channel().attr(WillMessage.WILL_KEY).getAndSet(null);
        if (will != null) {
            publishWill(ctx, will);
        }

        Session session = ctx.channel().attr(AuthenticationHandler.SESSION_KEY).get();
        if (session != null && session.detach(ctx.channel())) {
            qos2Store.clearIncoming(session.clientId());
            if (session.sessionExpiryInterval() == 0) {
                sessionRegistry.remove(session.clientId(), session);
            }
        }
        registry.removeChannel(ctx.channel());
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, MqttMessage msg) {
        if (msg.fixedHeader() == null) {
            return;
        }
        switch (msg.fixedHeader().messageType()) {
            case PINGREQ -> {
                var _ = ctx.writeAndFlush(PINGRESP);
            }
            case CONNECT -> {
                log.warn("Rejecting repeated CONNECT from {}", NetworkUtils.remoteAddress(ctx.channel()));
                MqttMessage disconnect = MqttMessageBuilders.disconnect()
                        .reasonCode(MqttReasonCodes.Disconnect.PROTOCOL_ERROR.byteValue())
                        .build();
                var _ = ctx.writeAndFlush(disconnect).addListener(ChannelFutureListener.CLOSE);
            }
            case DISCONNECT -> {
                WillMessage will = ctx.channel().attr(WillMessage.WILL_KEY).getAndSet(null);
                if (will != null) {
                    will.payload().release();
                }
                var _ = ctx.close();
            }
            case PUBLISH, SUBSCRIBE, UNSUBSCRIBE -> {
            }
            default -> log.debug("Unhandled message type from {}: {}",
                    NetworkUtils.remoteAddress(ctx.channel()), msg.fixedHeader().messageType());
        }
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) {
        if (evt instanceof IdleStateEvent) {
            log.debug("Client idle timeout: {}", NetworkUtils.remoteAddress(ctx.channel()));
            var _ = ctx.close();
            return;
        }
        ctx.fireUserEventTriggered(evt);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.warn("Exception on channel {}", NetworkUtils.remoteAddress(ctx.channel()), cause);
        var _ = ctx.close();
    }

    private void publishWill(ChannelHandlerContext ctx, WillMessage will) {
        User user = ctx.channel().attr(AuthenticationHandler.USER_KEY).get();
        if (user == null || !TopicValidator.isValid(will.topic()) || !user.canPublish(will.topic())) {
            log.warn("Rejected Will message for topic '{}'", will.topic());
            will.payload().release();
            return;
        }

        log.info("Publishing Will message for topic '{}'", will.topic());
        try {
            wal.append(new WalMessage(will.topic(), will.payload()).toBytes());
            storeRetainedWill(will);
            for (Delivery target : registry.findTargets(will.topic(), will.qos())) {
                delivery.deliver(target.channel(), will.topic(), target.qos(), false, will.payload());
            }
        } finally {
            will.payload().release();
        }
    }

    private void storeRetainedWill(WillMessage will) {
        if (!will.retain()) {
            return;
        }
        if (will.payload().readableBytes() == 0) {
            registry.clearRetained(will.topic());
        } else {
            registry.storeRetained(will.topic(),
                    new RetainedMessage(will.payload().retainedDuplicate(), will.qos(), 0));
        }
    }

}
