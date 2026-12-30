package dev.j3rrryy.loommq.server.handler;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

import dev.j3rrryy.loommq.broker.wal.Qos2Record;
import dev.j3rrryy.loommq.broker.wal.WalMessage;
import dev.j3rrryy.loommq.support.InMemoryWal;
import dev.j3rrryy.loommq.wal.FileWal;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class Qos2StateStoreTest {

    @TempDir
    private Path tempDir;

    private static Qos2Record.OutboundMessage message(String topic, String payload, boolean retain) {
        return new Qos2Record.OutboundMessage(topic, payload.getBytes(StandardCharsets.UTF_8), retain);
    }

    @Test
    void tracksInboundLifecycle() {
        Qos2StateStore store = new Qos2StateStore(new InMemoryWal());

        assertThat(store.isIncomingPending("client", 1)).isFalse();
        store.registerIncoming("client", 1);
        assertThat(store.isIncomingPending("client", 1)).isTrue();
        store.completeIncoming("client", 1);
        assertThat(store.isIncomingPending("client", 1)).isFalse();
    }

    @Test
    void tracksOutboundLifecycle() {
        Qos2StateStore store = new Qos2StateStore(new InMemoryWal());

        store.trackOutbound("client", 2, message("test/a", "payload", false));
        assertThat(store.isAwaitingPubRec("client", 2)).isTrue();
        assertThat(store.isAwaitingPubComp("client", 2)).isFalse();

        store.acknowledgeOutbound("client", 2);
        assertThat(store.isAwaitingPubRec("client", 2)).isFalse();
        assertThat(store.isAwaitingPubComp("client", 2)).isTrue();
        assertThat(store.isOutboundPending("client", 2)).isTrue();

        assertThat(store.completeOutbound("client", 2)).isTrue();
        assertThat(store.isOutboundPending("client", 2)).isFalse();
    }

    @Test
    void keepsPayloadUntilPubRec() {
        Qos2StateStore store = new Qos2StateStore(new InMemoryWal());

        store.trackOutbound("client", 2, message("test/a", "payload", true));

        List<Qos2StateStore.PendingOutbound> pending = store.pendingOutbound("client");
        assertThat(pending).hasSize(1);
        assertThat(pending.getFirst().packetId()).isEqualTo(2);
        assertThat(pending.getFirst().topic()).isEqualTo("test/a");
        assertThat(pending.getFirst().payload()).isEqualTo("payload".getBytes(StandardCharsets.UTF_8));
        assertThat(pending.getFirst().retain()).isTrue();

        store.acknowledgeOutbound("client", 2);

        pending = store.pendingOutbound("client");
        assertThat(pending).hasSize(1);
        assertThat(pending.getFirst().phase()).isEqualTo(Qos2Record.Phase.OUTBOUND_AWAITING_PUBCOMP);
        assertThat(pending.getFirst().payload()).isNull();
    }

    @Test
    void returnsEmptyPendingListForUnknownClient() {
        Qos2StateStore store = new Qos2StateStore(new InMemoryWal());

        assertThat(store.pendingOutbound("client")).isEmpty();
    }

    @Test
    void sortsPendingOutboundByPacketId() {
        Qos2StateStore store = new Qos2StateStore(new InMemoryWal());
        store.trackOutbound("client", 9, message("test/a", "second", false));
        store.trackOutbound("client", 3, message("test/b", "first", false));

        assertThat(store.pendingOutbound("client")).extracting(Qos2StateStore.PendingOutbound::packetId)
                .containsExactly(3, 9);
    }

    @Test
    void completeOutboundReportsUnknownPacket() {
        Qos2StateStore store = new Qos2StateStore(new InMemoryWal());

        assertThat(store.completeOutbound("client", 99)).isFalse();
    }

    @Test
    void keepsClientsSeparated() {
        Qos2StateStore store = new Qos2StateStore(new InMemoryWal());

        store.registerIncoming("first", 1);
        store.registerIncoming("second", 1);

        assertThat(store.isIncomingPending("first", 1)).isTrue();
        assertThat(store.isIncomingPending("second", 1)).isTrue();

        store.completeIncoming("first", 1);
        assertThat(store.isIncomingPending("first", 1)).isFalse();
        assertThat(store.isIncomingPending("second", 1)).isTrue();
    }

    @Test
    void clearsAllStateForClient() {
        Qos2StateStore store = new Qos2StateStore(new InMemoryWal());
        store.registerIncoming("client", 1);
        store.trackOutbound("client", 2, message("test/a", "payload", false));
        store.acknowledgeOutbound("client", 2);

        store.clear("client");

        assertThat(store.isIncomingPending("client", 1)).isFalse();
        assertThat(store.isOutboundPending("client", 2)).isFalse();
    }

    @Test
    void clearIncomingKeepsOutboundState() {
        Qos2StateStore store = new Qos2StateStore(new InMemoryWal());
        store.registerIncoming("client", 1);
        store.trackOutbound("client", 2, message("test/a", "payload", false));

        store.clearIncoming("client");

        assertThat(store.isIncomingPending("client", 1)).isFalse();
        assertThat(store.isAwaitingPubRec("client", 2)).isTrue();
    }

    @Test
    void clearIncomingWithoutStateDoesNotAppendRecord() {
        InMemoryWal wal = new InMemoryWal();

        new Qos2StateStore(wal).clearIncoming("client");

        assertThat(wal.records()).isEmpty();
    }

    @Test
    void clearWithoutStateDoesNotAppendRecord() {
        InMemoryWal wal = new InMemoryWal();
        Qos2StateStore store = new Qos2StateStore(wal);

        store.clear("client");

        assertThat(wal.records()).isEmpty();
    }

    @Test
    void restoresStateFromFileWal() {
        Path path = tempDir.resolve("wal.log");
        SimpleMeterRegistry registry = new SimpleMeterRegistry();

        try (FileWal wal = new FileWal(path, registry)) {
            Qos2StateStore store = new Qos2StateStore(wal);
            store.registerIncoming("client", 1);
            store.trackOutbound("client", 2, message("test/a", "payload", false));
            store.acknowledgeOutbound("client", 2);
            store.trackOutbound("client", 3, message("test/b", "kept", true));
            store.completeOutbound("client", 3);
        }

        try (FileWal wal = new FileWal(path, registry)) {
            Qos2StateStore store = new Qos2StateStore(wal);

            assertThat(store.isIncomingPending("client", 1)).isTrue();
            assertThat(store.isAwaitingPubRec("client", 2)).isFalse();
            assertThat(store.isAwaitingPubComp("client", 2)).isTrue();
            assertThat(store.isOutboundPending("client", 3)).isFalse();
        }
    }

    @Test
    void restoresPayloadForRetransmissionAfterRestart() {
        Path path = tempDir.resolve("wal.log");
        SimpleMeterRegistry registry = new SimpleMeterRegistry();

        try (FileWal wal = new FileWal(path, registry)) {
            new Qos2StateStore(wal).trackOutbound("client", 4, message("test/a", "replay me", true));
        }

        try (FileWal wal = new FileWal(path, registry)) {
            Qos2StateStore store = new Qos2StateStore(wal);
            List<Qos2StateStore.PendingOutbound> pending = store.pendingOutbound("client");

            assertThat(pending).hasSize(1);
            assertThat(pending.getFirst().phase()).isEqualTo(Qos2Record.Phase.OUTBOUND_AWAITING_PUBREC);
            assertThat(pending.getFirst().topic()).isEqualTo("test/a");
            assertThat(pending.getFirst().payload()).isEqualTo("replay me".getBytes(StandardCharsets.UTF_8));
            assertThat(pending.getFirst().retain()).isTrue();
        }
    }

    @Test
    void restoresClearRecord() {
        InMemoryWal wal = new InMemoryWal();
        Qos2StateStore first = new Qos2StateStore(wal);
        first.registerIncoming("client", 1);
        first.trackOutbound("client", 2, message("test/a", "payload", false));
        first.clear("client");

        Qos2StateStore second = new Qos2StateStore(wal);

        assertThat(second.isIncomingPending("client", 1)).isFalse();
        assertThat(second.isOutboundPending("client", 2)).isFalse();
    }

    @Test
    void ignoresMessageAndInvalidRecords() {
        InMemoryWal wal = new InMemoryWal();
        WalMessage message = new WalMessage("test/topic", Unpooled.copiedBuffer("payload",
                StandardCharsets.UTF_8));
        wal.append(message.toBytes());
        message.payload().release();
        wal.append(new byte[]{1, 2, 3});
        wal.append(new Qos2Record("client", 5, Qos2Record.Phase.INBOUND_RECEIVED).toBytes());

        Qos2StateStore store = new Qos2StateStore(wal);

        assertThat(store.isIncomingPending("client", 5)).isTrue();
    }

}
