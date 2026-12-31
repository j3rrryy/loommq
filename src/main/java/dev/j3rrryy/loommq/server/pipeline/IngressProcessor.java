package dev.j3rrryy.loommq.server.pipeline;

import dev.j3rrryy.loommq.auth.AuthenticationHandler;
import dev.j3rrryy.loommq.broker.retained.RetainedMessage;
import dev.j3rrryy.loommq.broker.routing.Delivery;
import dev.j3rrryy.loommq.broker.routing.SubscriptionRegistry;
import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.broker.wal.WalMessage;
import dev.j3rrryy.loommq.server.NetworkUtils;
import dev.j3rrryy.loommq.server.handler.MessageDelivery;
import dev.j3rrryy.loommq.server.handler.Qos2StateStore;
import dev.j3rrryy.loommq.wal.Wal;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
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
import lombok.extern.slf4j.Slf4j;

@Slf4j
public final class IngressProcessor {

    private static final int ERROR_REASON_CODE = 0x80;

    private final SubscriptionRegistry registry;
    private final Qos2StateStore qos2Store;
    private final Wal wal;
    private final MessageDelivery delivery;
    private final Counter publishCounter;
    private final Counter bytesReceivedCounter;
    private final Timer walAppendTimer;

    public IngressProcessor(SubscriptionRegistry registry, Qos2StateStore qos2Store, Wal wal,
                            MessageDelivery delivery, MeterRegistry meterRegistry) {
        this.registry = registry;
        this.qos2Store = qos2Store;
        this.wal = wal;
        this.delivery = delivery;
        this.publishCounter = Counter.builder("loommq.messages.publish").register(meterRegistry);
        this.bytesReceivedCounter = Counter.builder("loommq.bytes.received").register(meterRegistry);
        this.walAppendTimer = Timer.builder("loommq.latency.wal_append").register(meterRegistry);
    }

    private static Session session(Channel channel) {
        return channel.attr(AuthenticationHandler.SESSION_KEY).get();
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

    public void process(IngressEvent event) {
        switch (event.kind()) {
            case PUBLISH -> processPublish(event);
            case WILL -> processWill(event);
            case PUBACK -> processPubAck(event);
            case PUBREC -> processPubRec(event);
            case PUBREL -> processPubRel(event);
            case PUBCOMP -> processPubComp(event);
            case CLEAN_INCOMING -> processCleanIncoming(event);
            default -> throw new IllegalStateException("Unknown event kind: " + event.kind());
        }
        event.clear();
    }

    private void processPublish(IngressEvent event) {
        Channel channel = event.channel();
        String clientId = event.clientId();
        String topic = event.topic();
        int qos = event.qos();
        int packetId = event.packetId();
        byte[] payload = event.payload();

        if (qos == 2 && qos2Store.isIncomingPending(clientId, packetId)) {
            sendPubRec(channel, packetId, MqttReasonCodes.PubRec.SUCCESS.byteValue());
            return;
        }

        appendToWal(topic, payload);
        publishCounter.increment();
        bytesReceivedCounter.increment(payload.length);

        if (qos == 2) {
            qos2Store.registerIncoming(clientId, packetId);
            sendPubRec(channel, packetId, MqttReasonCodes.PubRec.SUCCESS.byteValue());
        }

        if (event.retain()) {
            storeRetained(topic, payload, qos, event.expiryTime());
        }

        deliverToTargets(topic, qos, payload);

        if (qos == 1) {
            MqttMessage pubAck = MqttMessageBuilders.pubAck()
                    .packetId(packetId)
                    .reasonCode(MqttReasonCodes.PubAck.SUCCESS.byteValue())
                    .build();
            var _ = channel.writeAndFlush(pubAck);
        }
    }

    private void processWill(IngressEvent event) {
        String topic = event.topic();
        byte[] payload = event.payload();

        appendToWal(topic, payload);
        publishCounter.increment();
        bytesReceivedCounter.increment(payload.length);

        if (event.retain()) {
            storeRetained(topic, payload, event.qos(), 0);
        }

        deliverToTargets(topic, event.qos(), payload);
    }

    private void processPubAck(IngressEvent event) {
        Session session = session(event.channel());
        if (session != null) {
            flushPending(event.channel(), session);
        }
    }

    private void processPubRec(IngressEvent event) {
        Channel channel = event.channel();
        int packetId = event.packetId();
        String clientId = event.clientId();
        Session session = session(channel);
        if ((event.reasonCode() & 0xFF) >= ERROR_REASON_CODE) {
            qos2Store.completeOutbound(clientId, packetId);
            if (session != null) {
                flushPending(channel, session);
            }
            return;
        }
        qos2Store.acknowledgeOutbound(clientId, packetId);
        var _ = channel.writeAndFlush(pubRel(packetId));
    }

    private void processPubRel(IngressEvent event) {
        qos2Store.completeIncoming(event.clientId(), event.packetId());
        var _ = event.channel().writeAndFlush(pubComp(event.packetId()));
    }

    private void processPubComp(IngressEvent event) {
        if (qos2Store.completeOutbound(event.clientId(), event.packetId())) {
            Session session = session(event.channel());
            if (session != null) {
                flushPending(event.channel(), session);
            }
        }
    }

    private void processCleanIncoming(IngressEvent event) {
        qos2Store.clearIncoming(event.clientId());
    }

    private void appendToWal(String topic, byte[] payload) {
        WalMessage walMessage = new WalMessage(topic, Unpooled.wrappedBuffer(payload));
        try {
            walAppendTimer.record(() -> wal.append(walMessage.toBytes()));
        } finally {
            walMessage.payload().release();
        }
    }

    private void storeRetained(String topic, byte[] payload, int qos, long expiryTime) {
        if (payload.length == 0) {
            registry.clearRetained(topic);
            return;
        }
        registry.storeRetained(topic, new RetainedMessage(Unpooled.wrappedBuffer(payload), qos, expiryTime));
    }

    private void deliverToTargets(String topic, int qos, byte[] payload) {
        ByteBuf payloadBuf = Unpooled.wrappedBuffer(payload);
        try {
            for (Delivery target : registry.findTargets(topic, qos)) {
                delivery.deliver(target.channel(), topic, target.qos(), false, payloadBuf);
            }
        } finally {
            payloadBuf.release();
        }
    }

    private void flushPending(Channel channel, Session session) {
        boolean hadPending = session.pendingCount() > 0;
        for (MqttPublishMessage message : session.releaseInFlightSlot()) {
            var _ = channel.writeAndFlush(message);
        }
        if (hadPending && session.pendingCount() == 0) {
            log.info("Backpressure resolved for client {}", NetworkUtils.remoteAddress(channel));
        }
    }

    private void sendPubRec(Channel channel, int packetId, byte reasonCode) {
        MqttMessage pubRec = new MqttMessage(
                new MqttFixedHeader(MqttMessageType.PUBREC, false, MqttQoS.AT_MOST_ONCE, false, 0),
                new MqttPubReplyMessageVariableHeader(packetId, reasonCode, MqttProperties.NO_PROPERTIES)
        );
        var _ = channel.writeAndFlush(pubRec);
    }

}
