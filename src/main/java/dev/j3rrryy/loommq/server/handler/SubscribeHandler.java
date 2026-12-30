package dev.j3rrryy.loommq.server.handler;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import dev.j3rrryy.loommq.auth.AuthenticationHandler;
import dev.j3rrryy.loommq.auth.User;
import dev.j3rrryy.loommq.broker.retained.RetainedDelivery;
import dev.j3rrryy.loommq.broker.routing.SubscriptionRegistry;
import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.broker.topic.TopicFilterValidator;
import dev.j3rrryy.loommq.broker.topic.TopicMatcher;
import dev.j3rrryy.loommq.broker.wal.WalMessage;
import dev.j3rrryy.loommq.server.NetworkUtils;
import dev.j3rrryy.loommq.wal.Wal;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessageIdAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttSubAckMessage;
import io.netty.handler.codec.mqtt.MqttSubAckPayload;
import io.netty.handler.codec.mqtt.MqttSubscribeMessage;
import io.netty.handler.codec.mqtt.MqttTopicSubscription;
import io.netty.util.AttributeKey;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@RequiredArgsConstructor
public final class SubscribeHandler extends SimpleChannelInboundHandler<MqttSubscribeMessage> {

    private static final String REPLAY_PROPERTY = "replay-from-offset";
    private static final AttributeKey<ReplayControl> REPLAY_CONTROL_KEY =
            AttributeKey.valueOf("loommq.replayControl");

    private final SubscriptionRegistry registry;
    private final Wal wal;
    private final MessageDelivery delivery;

    private static long getReplayOffset(MqttSubscribeMessage msg) {
        MqttProperties props = msg.idAndPropertiesVariableHeader().properties();
        if (props == null) {
            return -1;
        }
        MqttProperties.MqttProperty<?> property = props.getProperty(MqttProperties.USER_PROPERTY);
        if (!(property instanceof MqttProperties.UserProperties userProps)) {
            return -1;
        }
        for (MqttProperties.StringPair pair : userProps.value()) {
            if (REPLAY_PROPERTY.equals(pair.key)) {
                try {
                    return Long.parseLong(pair.value);
                } catch (NumberFormatException e) {
                    log.debug("Failed to parse offset", e);
                }
            }
        }
        return -1;
    }

    private static MqttSubAckMessage buildSubAck(int packetId, List<Integer> reasonCodes) {
        int[] codes = reasonCodes.stream().mapToInt(Integer::intValue).toArray();
        return new MqttSubAckMessage(
                new MqttFixedHeader(MqttMessageType.SUBACK, false, MqttQoS.AT_MOST_ONCE, false, 0),
                new MqttMessageIdAndPropertiesVariableHeader(packetId, MqttProperties.NO_PROPERTIES),
                new MqttSubAckPayload(codes)
        );
    }

    private static ReplayControl replayControl(Channel channel) {
        ReplayControl existing = channel.attr(REPLAY_CONTROL_KEY).get();
        if (existing != null) {
            return existing;
        }
        ReplayControl control = new ReplayControl();
        ReplayControl prev = channel.attr(REPLAY_CONTROL_KEY).setIfAbsent(control);
        return prev != null ? prev : control;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, MqttSubscribeMessage msg) {
        User user = ctx.channel().attr(AuthenticationHandler.USER_KEY).get();
        Session session = ctx.channel().attr(AuthenticationHandler.SESSION_KEY).get();
        int packetId = msg.variableHeader().messageId();
        List<Integer> reasonCodes = new ArrayList<>();
        List<Granted> granted = new ArrayList<>();
        long replayOffset = getReplayOffset(msg);

        for (MqttTopicSubscription sub : msg.payload().topicSubscriptions()) {
            String requested = sub.topicFilter();
            int qos = sub.qualityOfService().value();

            if (!TopicFilterValidator.isValid(requested)) {
                log.warn("Invalid filter '{}' from {}", requested, NetworkUtils.remoteAddress(ctx.channel()));
                reasonCodes.add((int) MqttReasonCodes.SubAck.TOPIC_FILTER_INVALID.byteValue());
                continue;
            }

            String actual = TopicFilterValidator.actualFilter(requested);
            String shareGroup = TopicFilterValidator.shareGroup(requested);

            if (user == null || !user.canSubscribe(actual)) {
                log.warn("User '{}' not authorized to subscribe to '{}'",
                        user != null ? user.username() : "unknown", requested);
                reasonCodes.add((int) MqttReasonCodes.SubAck.NOT_AUTHORIZED.byteValue());
                continue;
            }

            registry.subscribe(ctx.channel(), requested, qos, shareGroup);
            reasonCodes.add(qos);
            if (shareGroup == null) {
                granted.add(new Granted(actual, qos));
            }

            if (session != null) {
                session.addSubscription(requested, qos);
            }
        }

        var subAckFuture = ctx.writeAndFlush(buildSubAck(packetId, reasonCodes));
        subAckFuture.addListener(f -> {
            if (!f.isSuccess() || !ctx.channel().isActive()) {
                return;
            }
            for (Granted subscription : granted) {
                if (replayOffset >= 0) {
                    startReplay(ctx, subscription.filter(), replayOffset);
                } else {
                    sendRetainedMessages(ctx, subscription);
                }
            }
        });
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        ReplayControl control = ctx.channel().attr(REPLAY_CONTROL_KEY).get();
        if (control != null) {
            control.signal();
        }
        super.channelInactive(ctx);
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) throws Exception {
        ReplayControl control = ctx.channel().attr(REPLAY_CONTROL_KEY).get();
        if (control != null) {
            control.signal();
        }
        super.channelWritabilityChanged(ctx);
    }

    private void startReplay(ChannelHandlerContext ctx, String filter, long startOffset) {
        ReplayControl control = replayControl(ctx.channel());
        Thread.ofVirtual().start(() -> {
            log.info("Starting replay for filter '{}' from offset {}", filter, startOffset);
            long currentOffset = startOffset;
            long endOffset = wal.nextOffset();

            while (currentOffset < endOffset && ctx.channel().isActive()) {
                byte[] data = wal.read(currentOffset);
                if (data != null) {
                    if (!replayRecord(ctx, filter, data, control)) {
                        return;
                    }
                }
                currentOffset++;
            }
            log.info("Replay finished for filter '{}'", filter);
        });
    }

    private boolean replayRecord(ChannelHandlerContext ctx, String filter, byte[] data, ReplayControl control) {
        WalMessage message;
        try {
            message = WalMessage.fromBytes(data);
        } catch (RuntimeException e) {
            log.warn("Failed to parse WAL record", e);
            return true;
        }
        if (message == null) {
            return true;
        }
        try {
            if (!TopicMatcher.matches(filter, message.topic())) {
                return true;
            }
            boolean writable;
            try {
                writable = control.awaitWritable(ctx.channel());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
            if (!writable) {
                return false;
            }
            delivery.deliver(ctx.channel(), message.topic(), 0, false, message.payload());
            return true;
        } finally {
            message.payload().release();
        }
    }

    private void sendRetainedMessages(ChannelHandlerContext ctx, Granted subscription) {
        for (RetainedDelivery retained : registry.findRetained(subscription.filter())) {
            try {
                int qos = Math.min(retained.message().qos(), subscription.qos());
                delivery.deliver(ctx.channel(), retained.topic(), qos, true, retained.message().payload());
            } finally {
                retained.message().release();
            }
        }
    }

    private record Granted(String filter, int qos) {

    }

    private static final class ReplayControl {

        private final ReentrantLock lock = new ReentrantLock();
        private final Condition writable = lock.newCondition();

        void signal() {
            lock.lock();
            try {
                writable.signalAll();
            } finally {
                lock.unlock();
            }
        }

        boolean awaitWritable(Channel channel) throws InterruptedException {
            lock.lock();
            try {
                while (!channel.isWritable() && channel.isActive()) {
                    writable.await();
                }
                return channel.isWritable() && channel.isActive();
            } finally {
                lock.unlock();
            }
        }

    }

}
