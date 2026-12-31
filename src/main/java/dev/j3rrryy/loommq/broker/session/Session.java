package dev.j3rrryy.loommq.broker.session;

import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.netty.channel.Channel;
import io.netty.handler.codec.mqtt.MqttPublishMessage;

public final class Session {

    public static final int MAX_PENDING_MESSAGES = 10_000;

    private static final int DEFAULT_RECEIVE_MAXIMUM = 65535;

    private final String clientId;
    private final int sessionExpiryInterval;
    private final ConcurrentHashMap<String, Integer> subscriptions = new ConcurrentHashMap<>();
    private final Queue<MqttPublishMessage> pendingMessages = new ConcurrentLinkedQueue<>();
    private final AtomicReference<Channel> channel = new AtomicReference<>();
    private final AtomicInteger inFlightCount = new AtomicInteger();
    private final AtomicInteger pendingCount = new AtomicInteger();
    private final Object deliveryLock = new Object();
    private volatile int receiveMaximum;

    public Session(String clientId, int sessionExpiryInterval, int receiveMaximum) {
        this.clientId = clientId;
        this.sessionExpiryInterval = sessionExpiryInterval;
        this.receiveMaximum = normalizeReceiveMaximum(receiveMaximum);
    }

    private static int normalizeReceiveMaximum(int receiveMaximum) {
        return receiveMaximum == 0 ? DEFAULT_RECEIVE_MAXIMUM : receiveMaximum;
    }

    public String clientId() {
        return clientId;
    }

    public int sessionExpiryInterval() {
        return sessionExpiryInterval;
    }

    public ConcurrentHashMap<String, Integer> subscriptions() {
        return subscriptions;
    }

    public void addSubscription(String filter, int qos) {
        subscriptions.put(filter, qos);
    }

    public void removeSubscription(String filter) {
        subscriptions.remove(filter);
    }

    public int receiveMaximum() {
        return receiveMaximum;
    }

    public int inFlightCount() {
        return inFlightCount.get();
    }

    public int pendingCount() {
        return pendingCount.get();
    }

    public Channel channel() {
        return channel.get();
    }

    public Channel attach(Channel channel) {
        return this.channel.getAndSet(channel);
    }

    public boolean detach(Channel channel) {
        return this.channel.compareAndSet(channel, null);
    }

    public void acquireInFlightSlot() {
        inFlightCount.incrementAndGet();
    }

    public Admission admit(MqttPublishMessage message) {
        synchronized (deliveryLock) {
            if (inFlightCount.get() < receiveMaximum) {
                inFlightCount.incrementAndGet();
                return Admission.SENT;
            }
            if (pendingCount.get() >= MAX_PENDING_MESSAGES) {
                return Admission.DROPPED;
            }
            boolean first = pendingCount.get() == 0;
            pendingMessages.add(message);
            pendingCount.incrementAndGet();
            return first ? Admission.QUEUED : Admission.QUEUED_AGAIN;
        }
    }

    public List<MqttPublishMessage> releaseInFlightSlot() {
        synchronized (deliveryLock) {
            if (inFlightCount.get() > 0) {
                inFlightCount.decrementAndGet();
            }
            List<MqttPublishMessage> ready = new ArrayList<>();
            while (inFlightCount.get() < receiveMaximum && !pendingMessages.isEmpty()) {
                ready.add(pendingMessages.poll());
                pendingCount.decrementAndGet();
                inFlightCount.incrementAndGet();
            }
            return ready;
        }
    }

    public void resetForReconnect(int newReceiveMaximum) {
        synchronized (deliveryLock) {
            clearPending();
            inFlightCount.set(0);
            this.receiveMaximum = normalizeReceiveMaximum(newReceiveMaximum);
        }
    }

    public void clearPending() {
        MqttPublishMessage message;
        while ((message = pendingMessages.poll()) != null) {
            message.release();
        }
        pendingCount.set(0);
    }

    public enum Admission {
        SENT,
        QUEUED,
        QUEUED_AGAIN,
        DROPPED

    }

}
