package dev.j3rrryy.loommq.server.handler;

import java.util.concurrent.atomic.AtomicInteger;

import dev.j3rrryy.loommq.auth.AuthenticationHandler;
import dev.j3rrryy.loommq.auth.User;
import dev.j3rrryy.loommq.broker.routing.SubscriptionRegistry;
import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.broker.session.SessionRegistry;
import dev.j3rrryy.loommq.broker.session.WillMessage;
import dev.j3rrryy.loommq.broker.topic.TopicValidator;
import dev.j3rrryy.loommq.server.NetworkUtils;
import dev.j3rrryy.loommq.server.pipeline.IngressEvent;
import dev.j3rrryy.loommq.server.pipeline.IngressPipeline;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.netty.buffer.ByteBufUtil;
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
    private final SessionRegistry sessionRegistry;
    private final IngressPipeline ingressPipeline;
    private final AtomicInteger activeConnections;
    private final Counter connectionsTotal;
    private final Counter droppedPipelineFullCounter;

    public MqttConnectionHandler(SubscriptionRegistry registry, SessionRegistry sessionRegistry,
                                 IngressPipeline ingressPipeline, MeterRegistry meterRegistry,
                                 AtomicInteger activeConnections) {
        this.registry = registry;
        this.sessionRegistry = sessionRegistry;
        this.ingressPipeline = ingressPipeline;
        this.activeConnections = activeConnections;
        this.connectionsTotal = Counter.builder("loommq.connections.total").register(meterRegistry);
        this.droppedPipelineFullCounter = Counter.builder("loommq.messages.dropped")
                .tag("reason", "pipeline_full")
                .register(meterRegistry);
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
            handleWill(ctx, will);
        }

        Session session = ctx.channel().attr(AuthenticationHandler.SESSION_KEY).get();
        if (session != null && session.detach(ctx.channel())) {
            boolean accepted = ingressPipeline.submit(IngressEvent.Kind.CLEAN_INCOMING, ctx.channel(),
                    session.clientId(), null, null, 0, 0, false, 0L, (byte) 0);
            if (!accepted) {
                droppedPipelineFullCounter.increment();
                log.warn("Dropped CLEAN_INCOMING for client '{}': ingress pipeline full", session.clientId());
            }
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

    private void handleWill(ChannelHandlerContext ctx, WillMessage will) {
        User user = ctx.channel().attr(AuthenticationHandler.USER_KEY).get();
        if (user == null || !TopicValidator.isValid(will.topic()) || !user.canPublish(will.topic())) {
            log.warn("Rejected Will message for topic '{}'", will.topic());
            will.payload().release();
            return;
        }

        log.info("Publishing Will message for topic '{}'", will.topic());
        byte[] payload = ByteBufUtil.getBytes(will.payload());
        will.payload().release();
        Session session = ctx.channel().attr(AuthenticationHandler.SESSION_KEY).get();
        String clientId = session != null ? session.clientId() : ctx.channel().id().asLongText();
        boolean accepted = ingressPipeline.submit(IngressEvent.Kind.WILL, ctx.channel(), clientId, will.topic(),
                payload, will.qos(), 0, will.retain(), 0L, (byte) 0);
        if (!accepted) {
            droppedPipelineFullCounter.increment();
            log.warn("Dropped Will for topic '{}': publish pipeline full", will.topic());
        }
    }

}
