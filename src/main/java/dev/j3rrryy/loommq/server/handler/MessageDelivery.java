package dev.j3rrryy.loommq.server.handler;

import java.util.concurrent.atomic.AtomicInteger;

import dev.j3rrryy.loommq.auth.AuthenticationHandler;
import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.broker.wal.Qos2Record;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.channel.Channel;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.util.Attribute;
import io.netty.util.AttributeKey;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public final class MessageDelivery {

    private static final int MAX_PACKET_ID = 65535;
    private static final AttributeKey<AtomicInteger> PACKET_ID_KEY = AttributeKey.valueOf("loommq.packetId");

    private final Qos2StateStore store;
    private final Counter delivered;
    private final Counter bytesSent;
    private final Counter dropped;
    private final Counter backpressureEvents;
    private final Timer deliveryTimer;

    public MessageDelivery(Qos2StateStore store, MeterRegistry registry) {
        this.store = store;
        this.delivered = Counter.builder("loommq.messages.deliver").register(registry);
        this.bytesSent = Counter.builder("loommq.bytes.sent").register(registry);
        this.dropped = Counter.builder("loommq.messages.dropped").tag("reason", "backpressure").register(registry);
        this.backpressureEvents = Counter.builder("loommq.backpressure.events").register(registry);
        this.deliveryTimer = Timer.builder("loommq.latency.delivery").register(registry);
    }

    private static MqttPublishMessage publish(String topic, int qos, int packetId, boolean retained,
                                              ByteBuf payload) {
        MqttMessageBuilders.PublishBuilder builder = MqttMessageBuilders.publish()
                .topicName(topic)
                .qos(MqttQoS.valueOf(qos))
                .retained(retained)
                .payload(payload.duplicate());
        if (packetId > 0) {
            builder.messageId(packetId);
        }
        return builder.build();
    }

    private static AtomicInteger packetIds(Channel channel) {
        Attribute<AtomicInteger> attribute = channel.attr(PACKET_ID_KEY);
        AtomicInteger ids = new AtomicInteger();
        AtomicInteger racing = attribute.setIfAbsent(ids);
        return racing == null ? ids : racing;
    }

    private int nextPacketId(Channel channel) {
        int id;
        do {
            id = packetIds(channel).updateAndGet(value -> value % MAX_PACKET_ID + 1);
        } while (store.isOutboundPending(Qos2Handler.clientId(channel), id));
        return id;
    }

    public void deliver(Channel channel, String topic, int qos, boolean retained, ByteBuf payload) {
        int packetId = qos > 0 ? nextPacketId(channel) : 0;
        MqttPublishMessage message = publish(topic, qos, packetId, retained, payload);
        Session session = channel.attr(AuthenticationHandler.SESSION_KEY).get();
        Session.Admission admission = session == null || qos == 0
                ? Session.Admission.SENT
                : session.admit(message);
        if (admission == Session.Admission.DROPPED) {
            message.release();
            dropped.increment();
            return;
        }
        trackOutbound(channel, packetId, topic, qos, retained, payload);
        if (admission == Session.Admission.SENT) {
            send(channel, message, payload);
        } else if (admission == Session.Admission.QUEUED) {
            reportBackpressure(channel, session);
        }
    }

    private void trackOutbound(Channel channel, int packetId, String topic, int qos, boolean retained,
                               ByteBuf payload) {
        if (qos == MqttQoS.EXACTLY_ONCE.value()) {
            store.trackOutbound(Qos2Handler.clientId(channel), packetId,
                    new Qos2Record.OutboundMessage(topic, ByteBufUtil.getBytes(payload), retained));
        }
    }

    private void reportBackpressure(Channel channel, Session session) {
        backpressureEvents.increment();
        log.warn("Backpressure started for client {}. In-flight: {}, max: {}",
                Qos2Handler.clientId(channel), session.inFlightCount(), session.receiveMaximum());
    }

    private void send(Channel channel, MqttPublishMessage message, ByteBuf payload) {
        deliveryTimer.record(() -> {
            var _ = channel.writeAndFlush(message);
        });
        delivered.increment();
        bytesSent.increment(payload.readableBytes());
    }

}
