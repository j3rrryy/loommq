package dev.j3rrryy.loommq.server.handler;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import dev.j3rrryy.loommq.broker.wal.Qos2Record;
import dev.j3rrryy.loommq.wal.Wal;

public final class Qos2StateStore {

    private final Wal wal;
    private final Map<String, Map<Integer, PendingOutbound>> outbound = new ConcurrentHashMap<>();
    private final Map<String, Set<Integer>> incoming = new ConcurrentHashMap<>();

    public Qos2StateStore(Wal wal) {
        this.wal = wal;
        wal.replay(this::recover);
    }

    public boolean isIncomingPending(String clientId, int packetId) {
        Set<Integer> ids = incoming.get(clientId);
        return ids != null && ids.contains(packetId);
    }

    public void registerIncoming(String clientId, int packetId) {
        append(clientId, packetId, Qos2Record.Phase.INBOUND_RECEIVED);
        incoming.computeIfAbsent(clientId, _ -> ConcurrentHashMap.newKeySet()).add(packetId);
    }

    public void completeIncoming(String clientId, int packetId) {
        append(clientId, packetId, Qos2Record.Phase.INBOUND_COMPLETED);
        removeIncoming(clientId, packetId);
    }

    public void clearIncoming(String clientId) {
        Set<Integer> ids = incoming.get(clientId);
        if (ids != null) {
            for (int packetId : ids) {
                completeIncoming(clientId, packetId);
            }
        }
    }

    public void trackOutbound(String clientId, int packetId, Qos2Record.OutboundMessage message) {
        append(clientId, packetId, Qos2Record.Phase.OUTBOUND_AWAITING_PUBREC, message);
        putOutbound(clientId, new PendingOutbound(packetId, Qos2Record.Phase.OUTBOUND_AWAITING_PUBREC,
                message.topic(), message.payload(), message.retain()));
    }

    public void acknowledgeOutbound(String clientId, int packetId) {
        append(clientId, packetId, Qos2Record.Phase.OUTBOUND_AWAITING_PUBCOMP, null);
        putOutbound(clientId, new PendingOutbound(packetId, Qos2Record.Phase.OUTBOUND_AWAITING_PUBCOMP,
                null, null, false));
    }

    public boolean completeOutbound(String clientId, int packetId) {
        boolean known = isOutboundPending(clientId, packetId);
        append(clientId, packetId, Qos2Record.Phase.OUTBOUND_COMPLETED, null);
        removeOutbound(clientId, packetId);
        return known;
    }

    public boolean isOutboundPending(String clientId, int packetId) {
        return outboundMessage(clientId, packetId) != null;
    }

    public boolean isAwaitingPubRec(String clientId, int packetId) {
        return hasPhase(clientId, packetId, Qos2Record.Phase.OUTBOUND_AWAITING_PUBREC);
    }

    public boolean isAwaitingPubComp(String clientId, int packetId) {
        return hasPhase(clientId, packetId, Qos2Record.Phase.OUTBOUND_AWAITING_PUBCOMP);
    }

    public List<PendingOutbound> pendingOutbound(String clientId) {
        Map<Integer, PendingOutbound> messages = outbound.get(clientId);
        if (messages == null || messages.isEmpty()) {
            return List.of();
        }
        return messages.values().stream()
                .sorted(Comparator.comparingInt(PendingOutbound::packetId))
                .toList();
    }

    public void clear(String clientId) {
        if (!incoming.containsKey(clientId) && !outbound.containsKey(clientId)) {
            return;
        }
        append(clientId, 0, Qos2Record.Phase.CLEAR, null);
        incoming.remove(clientId);
        outbound.remove(clientId);
    }

    private void recover(byte[] bytes) {
        Qos2Record record = Qos2Record.fromBytes(bytes);
        if (record == null) {
            return;
        }
        String clientId = record.clientId();
        int packetId = record.packetId();
        Qos2Record.OutboundMessage message = record.message();
        switch (record.phase()) {
            case INBOUND_RECEIVED ->
                    incoming.computeIfAbsent(clientId, _ -> ConcurrentHashMap.newKeySet()).add(packetId);
            case INBOUND_COMPLETED -> removeIncoming(clientId, packetId);
            case OUTBOUND_AWAITING_PUBREC -> putOutbound(clientId, new PendingOutbound(packetId, record.phase(),
                    message != null ? message.topic() : null,
                    message != null ? message.payload() : null,
                    message != null && message.retain()));
            case OUTBOUND_AWAITING_PUBCOMP ->
                    putOutbound(clientId, new PendingOutbound(packetId, record.phase(), null, null, false));
            case OUTBOUND_COMPLETED -> removeOutbound(clientId, packetId);
            case CLEAR -> {
                incoming.remove(clientId);
                outbound.remove(clientId);
            }
            default -> throw new IllegalStateException("Unknown phase: " + record.phase());
        }
    }

    private void append(String clientId, int packetId, Qos2Record.Phase phase) {
        wal.append(new Qos2Record(clientId, packetId, phase).toBytes());
    }

    private void append(String clientId, int packetId, Qos2Record.Phase phase,
                        Qos2Record.OutboundMessage message) {
        wal.append(new Qos2Record(clientId, packetId, phase, message).toBytes());
    }

    private void putOutbound(String clientId, PendingOutbound message) {
        outbound.computeIfAbsent(clientId, _ -> new ConcurrentHashMap<>())
                .put(message.packetId(), message);
    }

    private PendingOutbound outboundMessage(String clientId, int packetId) {
        Map<Integer, PendingOutbound> messages = outbound.get(clientId);
        return messages == null ? null : messages.get(packetId);
    }

    private boolean hasPhase(String clientId, int packetId, Qos2Record.Phase phase) {
        PendingOutbound message = outboundMessage(clientId, packetId);
        return message != null && message.phase() == phase;
    }

    private void removeOutbound(String clientId, int packetId) {
        outbound.computeIfPresent(clientId, (_, messages) -> {
            messages.remove(packetId);
            return messages.isEmpty() ? null : messages;
        });
    }

    private void removeIncoming(String clientId, int packetId) {
        incoming.computeIfPresent(clientId, (_, ids) -> {
            ids.remove(packetId);
            return ids.isEmpty() ? null : ids;
        });
    }

    @SuppressWarnings("ArrayRecordComponent")
    public record PendingOutbound(int packetId, Qos2Record.Phase phase, String topic, byte[] payload,
                                  boolean retain) {

    }

}
