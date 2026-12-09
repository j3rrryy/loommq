package dev.j3rrryy.loommq.server.handler;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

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

        store.trackOutbound("client", 2);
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
        store.trackOutbound("client", 2);
        store.acknowledgeOutbound("client", 2);

        store.clear("client");

        assertThat(store.isIncomingPending("client", 1)).isFalse();
        assertThat(store.isOutboundPending("client", 2)).isFalse();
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
            store.trackOutbound("client", 2);
            store.acknowledgeOutbound("client", 2);
            store.trackOutbound("client", 3);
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
    void restoresClearRecord() {
        InMemoryWal wal = new InMemoryWal();
        Qos2StateStore first = new Qos2StateStore(wal);
        first.registerIncoming("client", 1);
        first.trackOutbound("client", 2);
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
