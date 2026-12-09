package dev.j3rrryy.loommq.server.handler;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import dev.j3rrryy.loommq.broker.wal.Qos2Record;
import dev.j3rrryy.loommq.wal.Wal;

public final class Qos2StateStore {

    private final Wal wal;
    private final Map<String, Set<Integer>> incoming = new ConcurrentHashMap<>();
    private final Map<String, Set<Integer>> awaitingPubRec = new ConcurrentHashMap<>();
    private final Map<String, Set<Integer>> awaitingPubComp = new ConcurrentHashMap<>();

    public Qos2StateStore(Wal wal) {
        this.wal = wal;
        wal.replay(this::recover);
    }

    private static boolean contains(Map<String, Set<Integer>> index, String clientId, int packetId) {
        Set<Integer> ids = index.get(clientId);
        return ids != null && ids.contains(packetId);
    }

    private static void add(Map<String, Set<Integer>> index, String clientId, int packetId) {
        index.computeIfAbsent(clientId, _ -> ConcurrentHashMap.newKeySet()).add(packetId);
    }

    private static void remove(Map<String, Set<Integer>> index, String clientId, int packetId) {
        index.computeIfPresent(clientId, (_, ids) -> {
            ids.remove(packetId);
            return ids.isEmpty() ? null : ids;
        });
    }

    public boolean isIncomingPending(String clientId, int packetId) {
        return contains(incoming, clientId, packetId);
    }

    public void registerIncoming(String clientId, int packetId) {
        append(clientId, packetId, Qos2Record.Phase.INBOUND_RECEIVED);
        add(incoming, clientId, packetId);
    }

    public void completeIncoming(String clientId, int packetId) {
        append(clientId, packetId, Qos2Record.Phase.INBOUND_COMPLETED);
        remove(incoming, clientId, packetId);
    }

    public void trackOutbound(String clientId, int packetId) {
        append(clientId, packetId, Qos2Record.Phase.OUTBOUND_AWAITING_PUBREC);
        add(awaitingPubRec, clientId, packetId);
    }

    public void acknowledgeOutbound(String clientId, int packetId) {
        append(clientId, packetId, Qos2Record.Phase.OUTBOUND_AWAITING_PUBCOMP);
        remove(awaitingPubRec, clientId, packetId);
        add(awaitingPubComp, clientId, packetId);
    }

    public boolean completeOutbound(String clientId, int packetId) {
        boolean known = isAwaitingPubRec(clientId, packetId) || isAwaitingPubComp(clientId, packetId);
        append(clientId, packetId, Qos2Record.Phase.OUTBOUND_COMPLETED);
        remove(awaitingPubRec, clientId, packetId);
        remove(awaitingPubComp, clientId, packetId);
        return known;
    }

    public boolean isOutboundPending(String clientId, int packetId) {
        return isAwaitingPubRec(clientId, packetId) || isAwaitingPubComp(clientId, packetId);
    }

    public boolean isAwaitingPubRec(String clientId, int packetId) {
        return contains(awaitingPubRec, clientId, packetId);
    }

    public boolean isAwaitingPubComp(String clientId, int packetId) {
        return contains(awaitingPubComp, clientId, packetId);
    }

    public void clear(String clientId) {
        if (!incoming.containsKey(clientId) && !awaitingPubRec.containsKey(clientId)
                && !awaitingPubComp.containsKey(clientId)) {
            return;
        }
        append(clientId, 0, Qos2Record.Phase.CLEAR);
        incoming.remove(clientId);
        awaitingPubRec.remove(clientId);
        awaitingPubComp.remove(clientId);
    }

    private void recover(byte[] bytes) {
        Qos2Record record = Qos2Record.fromBytes(bytes);
        if (record == null) {
            return;
        }
        String clientId = record.clientId();
        int packetId = record.packetId();
        switch (record.phase()) {
            case INBOUND_RECEIVED -> add(incoming, clientId, packetId);
            case INBOUND_COMPLETED -> remove(incoming, clientId, packetId);
            case OUTBOUND_AWAITING_PUBREC -> add(awaitingPubRec, clientId, packetId);
            case OUTBOUND_AWAITING_PUBCOMP -> {
                remove(awaitingPubRec, clientId, packetId);
                add(awaitingPubComp, clientId, packetId);
            }
            case OUTBOUND_COMPLETED -> {
                remove(awaitingPubRec, clientId, packetId);
                remove(awaitingPubComp, clientId, packetId);
            }
            case CLEAR -> {
                incoming.remove(clientId);
                awaitingPubRec.remove(clientId);
                awaitingPubComp.remove(clientId);
            }
            default -> throw new IllegalStateException("Unknown phase: " + record.phase());
        }
    }

    private void append(String clientId, int packetId, Qos2Record.Phase phase) {
        wal.append(new Qos2Record(clientId, packetId, phase).toBytes());
    }

}
