package dev.j3rrryy.loommq.auth;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import dev.j3rrryy.loommq.broker.routing.SubscriptionRegistry;
import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.broker.session.SessionRegistry;
import dev.j3rrryy.loommq.broker.session.WillMessage;
import dev.j3rrryy.loommq.broker.wal.Qos2Record;
import dev.j3rrryy.loommq.config.Config;
import dev.j3rrryy.loommq.server.handler.MessageDelivery;
import dev.j3rrryy.loommq.server.handler.MqttConnectionHandler;
import dev.j3rrryy.loommq.server.handler.Qos2Handler;
import dev.j3rrryy.loommq.server.handler.Qos2StateStore;
import dev.j3rrryy.loommq.server.pipeline.IngressProcessor;
import dev.j3rrryy.loommq.server.pipeline.InlineIngressPipeline;
import dev.j3rrryy.loommq.support.InMemoryWal;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttConnAckVariableHeader;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttReasonCodeAndPropertiesVariableHeader;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AuthenticationHandlerTest {

    private final List<EmbeddedChannel> channels = new ArrayList<>();
    @TempDir
    private Path tempDir;
    private SimpleMeterRegistry registry;
    private AtomicInteger activeConnections;
    private InMemoryWal wal;
    private YamlUserStore userStore;
    private ConnectionRateLimiter rateLimiter;
    private SessionRegistry sessions;
    private SubscriptionRegistry subscriptions;
    private Qos2StateStore qos2Store;
    private Qos2Handler qos2Handler;
    private EmbeddedChannel channel;

    private static MqttConnectMessage connect(String clientId, String username, String password,
                                              boolean cleanStart) {
        return MqttMessageBuilders.connect()
                .protocolVersion(MqttVersion.MQTT_5)
                .clientId(clientId)
                .cleanSession(cleanStart)
                .username(username)
                .password(password.getBytes(StandardCharsets.UTF_8))
                .build();
    }

    private static MqttConnectReturnCode connAckCode(EmbeddedChannel channel) {
        MqttMessage connAck = channel.readOutbound();
        MqttConnAckVariableHeader header = (MqttConnAckVariableHeader) connAck.variableHeader();
        return header.connectReturnCode();
    }

    private static MqttProperties sessionExpiry(int seconds) {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(MqttProperties.SESSION_EXPIRY_INTERVAL, seconds));
        return properties;
    }

    @BeforeEach
    void setUp() throws IOException {
        registry = new SimpleMeterRegistry();
        activeConnections = new AtomicInteger();
        wal = new InMemoryWal();
        Path users = tempDir.resolve("users.yaml");
        Files.writeString(users, """
                users:
                  - username: alice
                    password: secret
                    permissions:
                      - action: all
                        topic: "#"
                """);
        userStore = new YamlUserStore(users, registry);
        rateLimiter = new ConnectionRateLimiter(new Config.RateLimitConfig(3, 60, 300));
        sessions = new SessionRegistry(registry);
        subscriptions = new SubscriptionRegistry(registry);
        qos2Store = new Qos2StateStore(new InMemoryWal());
        qos2Handler = new Qos2Handler(qos2Store, new InlineIngressPipeline(
                new IngressProcessor(subscriptions, qos2Store, wal,
                        new MessageDelivery(qos2Store, registry), registry)), registry);
        channel = newChannel(Runnable::run);
    }

    @AfterEach
    void tearDown() {
        for (EmbeddedChannel open : channels) {
            open.finishAndReleaseAll();
        }
        rateLimiter.close();
        registry.close();
    }

    @Test
    void acceptsValidConnect() {
        connect(channel, connect("client-1", "alice", "secret", true));

        MqttMessage connAck = channel.readOutbound();
        assertThat(connAck.fixedHeader().messageType()).isEqualTo(MqttMessageType.CONNACK);
        MqttConnAckVariableHeader header = (MqttConnAckVariableHeader) connAck.variableHeader();
        assertThat(header.connectReturnCode()).isEqualTo(MqttConnectReturnCode.CONNECTION_ACCEPTED);
        assertThat(header.isSessionPresent()).isFalse();
        assertThat(channel.attr(AuthenticationHandler.USER_KEY).get().username()).isEqualTo("alice");
        assertThat(channel.attr(AuthenticationHandler.SESSION_KEY).get().clientId()).isEqualTo("client-1");
    }

    @Test
    void rejectsUnsupportedProtocolVersion() {
        connect(channel, MqttMessageBuilders.connect()
                .protocolVersion(MqttVersion.MQTT_3_1_1)
                .clientId("client-1")
                .cleanSession(true)
                .username("alice")
                .password("secret".getBytes(StandardCharsets.UTF_8))
                .build());

        assertThat(connAckCode(channel))
                .isEqualTo(MqttConnectReturnCode.CONNECTION_REFUSED_UNACCEPTABLE_PROTOCOL_VERSION);
    }

    @Test
    void rejectsBadCredentials() {
        connect(channel, connect("client-1", "alice", "wrong", true));

        assertThat(connAckCode(channel))
                .isEqualTo(MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD);
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void rejectsRateLimitedConnect() {
        rateLimiter.recordFailure("unknown");
        rateLimiter.recordFailure("unknown");
        rateLimiter.recordFailure("unknown");

        connect(channel, connect("client-1", "alice", "secret", true));

        assertThat(connAckCode(channel)).isEqualTo(MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_BUSY);
        assertThat(registry.counter("loommq.auth.rate_limited").count()).isEqualTo(1.0);
    }

    @Test
    void generatesClientIdWhenMissing() {
        connect(channel, connect("", "alice", "secret", true));

        MqttMessage connAck = channel.readOutbound();
        MqttConnAckVariableHeader header =
                (MqttConnAckVariableHeader) connAck.variableHeader();
        MqttProperties.StringProperty assigned = (MqttProperties.StringProperty) header.properties()
                .getProperty(MqttProperties.ASSIGNED_CLIENT_IDENTIFIER);
        assertThat(assigned).isNotNull();
        assertThat(assigned.value()).startsWith("auto-");
        assertThat(channel.attr(AuthenticationHandler.SESSION_KEY).get().clientId()).isEqualTo(assigned.value());
    }

    @Test
    void rejectsMissingClientIdWithoutCleanStart() {
        connect(channel, connect("", "alice", "secret", false));

        assertThat(connAckCode(channel))
                .isEqualTo(MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID);
    }

    @Test
    void restoresPersistentSessionAndSubscriptions() {
        Session existing = new Session("client-1", 60, 10);
        existing.addSubscription("test/#", 1);
        sessions.put(existing);

        connect(channel, connect("client-1", "alice", "secret", false));

        MqttMessage connAck = channel.readOutbound();
        MqttConnAckVariableHeader header = (MqttConnAckVariableHeader) connAck.variableHeader();
        assertThat(header.isSessionPresent()).isTrue();
        assertThat(subscriptions.findTargets("test/a", 0)).hasSize(1);
    }

    @Test
    void cleanStartClearsQos2State() {
        qos2Store.registerIncoming("client-1", 5);

        connect(channel, connect("client-1", "alice", "secret", true));

        assertThat(qos2Store.isIncomingPending("client-1", 5)).isFalse();
    }

    @Test
    void retransmitsDuplicatePublishOnSessionRecovery() {
        Session existing = new Session("client-1", 60, 10);
        sessions.put(existing);
        qos2Store.trackOutbound("client-1", 42, new Qos2Record.OutboundMessage("test/a",
                "hello".getBytes(StandardCharsets.UTF_8), false));

        connect(channel, connect("client-1", "alice", "secret", false));

        MqttMessage connAck = channel.readOutbound();
        assertThat(((MqttConnAckVariableHeader) connAck.variableHeader()).isSessionPresent()).isTrue();
        MqttPublishMessage resent = channel.readOutbound();
        assertThat(resent.fixedHeader().messageType()).isEqualTo(MqttMessageType.PUBLISH);
        assertThat(resent.fixedHeader().isDup()).isTrue();
        assertThat(resent.fixedHeader().qosLevel()).isEqualTo(MqttQoS.EXACTLY_ONCE);
        assertThat(resent.variableHeader().topicName()).isEqualTo("test/a");
        assertThat(resent.variableHeader().packetId()).isEqualTo(42);
        assertThat(resent.payload().toString(StandardCharsets.UTF_8)).isEqualTo("hello");
        ReferenceCountUtil.release(resent);
    }

    @Test
    void retransmitsPubRelWhenClientAcknowledgedBeforeDisconnect() {
        Session existing = new Session("client-1", 60, 10);
        sessions.put(existing);
        qos2Store.trackOutbound("client-1", 43, new Qos2Record.OutboundMessage("test/a",
                "hello".getBytes(StandardCharsets.UTF_8), false));
        qos2Store.acknowledgeOutbound("client-1", 43);

        connect(channel, connect("client-1", "alice", "secret", false));

        channel.readOutbound();
        MqttMessage resent = channel.readOutbound();
        assertThat(resent.fixedHeader().messageType()).isEqualTo(MqttMessageType.PUBREL);
        assertThat(resent.fixedHeader().qosLevel()).isEqualTo(MqttQoS.AT_LEAST_ONCE);
        assertThat(((MqttMessageIdVariableHeader) resent.variableHeader())
                .messageId()).isEqualTo(43);
        ReferenceCountUtil.release(resent);
    }

    @Test
    void cleanStartDoesNotRetransmitPendingOutbound() {
        qos2Store.trackOutbound("client-1", 44, new Qos2Record.OutboundMessage("test/a",
                "hello".getBytes(StandardCharsets.UTF_8), false));

        connect(channel, connect("client-1", "alice", "secret", true));

        channel.readOutbound();
        Object resent = channel.readOutbound();
        assertThat(resent).isNull();
        assertThat(qos2Store.isOutboundPending("client-1", 44)).isFalse();
    }

    @Test
    void storesWillMessageFromConnect() {
        connect(channel, MqttMessageBuilders.connect()
                .protocolVersion(MqttVersion.MQTT_5)
                .clientId("client-1")
                .cleanSession(true)
                .username("alice")
                .password("secret".getBytes(StandardCharsets.UTF_8))
                .willFlag(true)
                .willTopic("will/topic")
                .willMessage("bye".getBytes(StandardCharsets.UTF_8))
                .willQoS(MqttQoS.EXACTLY_ONCE)
                .willRetain(true)
                .build());

        WillMessage will = channel.attr(WillMessage.WILL_KEY).get();
        assertThat(will.topic()).isEqualTo("will/topic");
        assertThat(will.payload().toString(StandardCharsets.UTF_8)).isEqualTo("bye");
        assertThat(will.qos()).isEqualTo(2);
        assertThat(will.retain()).isTrue();

        connect(channel, new MqttMessage(new MqttFixedHeader(MqttMessageType.DISCONNECT, false,
                MqttQoS.AT_MOST_ONCE, false, 0)));

        assertThat(channel.attr(WillMessage.WILL_KEY).get()).isNull();
        assertThat(will.payload().refCnt()).isZero();
        assertThat(wal.nextOffset()).isZero();
    }

    @Test
    void readsSessionExpiryAndReceiveMaximum() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(MqttProperties.SESSION_EXPIRY_INTERVAL, 120));
        properties.add(new MqttProperties.IntegerProperty(MqttProperties.RECEIVE_MAXIMUM, 7));

        connect(channel, MqttMessageBuilders.connect()
                .protocolVersion(MqttVersion.MQTT_5)
                .clientId("client-1")
                .cleanSession(true)
                .username("alice")
                .password("secret".getBytes(StandardCharsets.UTF_8))
                .properties(properties)
                .build());

        Session session = channel.attr(AuthenticationHandler.SESSION_KEY).get();
        assertThat(session.sessionExpiryInterval()).isEqualTo(120);
        assertThat(session.receiveMaximum()).isEqualTo(7);
    }

    @Test
    void closesConnectionOnMessageBeforeConnect() {
        connect(channel, new MqttMessage(new MqttFixedHeader(MqttMessageType.PINGREQ, false,
                MqttQoS.AT_MOST_ONCE, false, 0)));

        assertThat(channel.isOpen()).isFalse();
        assertThat(channel.attr(AuthenticationHandler.SESSION_KEY).get()).isNull();
    }

    @Test
    void closesConnectionOnPublishBeforeConnectWithoutException() {
        List<Throwable> exceptions = new ArrayList<>();
        EmbeddedChannel unauthenticated = new EmbeddedChannel(
                new AuthenticationHandler(userStore, rateLimiter, sessions, subscriptions, registry, qos2Handler,
                        Runnable::run),
                new ChannelInboundHandlerAdapter() {
                    @Override
                    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                        exceptions.add(cause);
                    }
                });
        channels.add(unauthenticated);
        MqttPublishMessage publish = MqttMessageBuilders.publish()
                .topicName("test/a")
                .qos(MqttQoS.AT_LEAST_ONCE)
                .messageId(1)
                .payload(Unpooled.copiedBuffer("hello", StandardCharsets.UTF_8))
                .build();

        unauthenticated.writeInbound(publish);

        assertThat(unauthenticated.isOpen()).isFalse();
        assertThat(exceptions).isEmpty();
        assertThat(sessions.get("client-1")).isNull();
    }

    @Test
    void authenticatesOutsideEventLoop() throws InterruptedException {
        AtomicReference<Thread> authThread = new AtomicReference<>();
        CountDownLatch authenticated = new CountDownLatch(1);
        channel = newChannel(task -> Thread.ofVirtual().start(() -> {
            authThread.set(Thread.currentThread());
            task.run();
            authenticated.countDown();
        }));

        connect(channel, connect("client-1", "alice", "secret", true));
        assertThat(authenticated.await(5, TimeUnit.SECONDS)).isTrue();
        channel.runPendingTasks();

        assertThat(authThread.get()).isNotSameAs(Thread.currentThread());
        assertThat(channel.attr(AuthenticationHandler.USER_KEY).get().username()).isEqualTo("alice");
        assertThat(((MqttMessage) channel.readOutbound()).fixedHeader().messageType())
                .isEqualTo(MqttMessageType.CONNACK);
    }

    @Test
    void secondConnectionTakesOverExistingConnection() {
        connect(channel, connect("client-1", "alice", "secret", false));
        channel.readOutbound();
        EmbeddedChannel replacement = newChannel(Runnable::run);

        connect(replacement, connect("client-1", "alice", "secret", false));

        MqttConnAckVariableHeader header =
                (MqttConnAckVariableHeader) ((MqttMessage) replacement.readOutbound()).variableHeader();
        assertThat(header.isSessionPresent()).isTrue();
        assertThat(channel.isOpen()).isFalse();
        MqttMessage disconnect = channel.readOutbound();
        assertThat(disconnect.fixedHeader().messageType()).isEqualTo(MqttMessageType.DISCONNECT);
        assertThat(((MqttReasonCodeAndPropertiesVariableHeader) disconnect.variableHeader()).reasonCode())
                .isEqualTo(MqttReasonCodes.Disconnect.SESSION_TAKEN_OVER.byteValue());
        Session session = sessions.get("client-1");
        assertThat(session).isNotNull();
        assertThat(session.channel()).isSameAs(replacement);
    }

    @Test
    void takenOverConnectionKeepsSessionAndSkipsWill() {
        connect(channel, MqttMessageBuilders.connect()
                .protocolVersion(MqttVersion.MQTT_5)
                .clientId("client-1")
                .cleanSession(false)
                .username("alice")
                .password("secret".getBytes(StandardCharsets.UTF_8))
                .properties(sessionExpiry(60))
                .willFlag(true)
                .willTopic("will/topic")
                .willMessage("bye".getBytes(StandardCharsets.UTF_8))
                .build());
        channel.readOutbound();
        Session session = channel.attr(AuthenticationHandler.SESSION_KEY).get();
        ByteBuf willPayload = channel.attr(WillMessage.WILL_KEY).get().payload();
        EmbeddedChannel replacement = newChannel(Runnable::run);

        connect(replacement, connect("client-1", "alice", "secret", false));
        replacement.readOutbound();

        assertThat(channel.isOpen()).isFalse();
        assertThat(willPayload.refCnt()).isZero();
        assertThat(wal.nextOffset()).isZero();
        assertThat(sessions.get("client-1")).isSameAs(session);
        assertThat(replacement.attr(AuthenticationHandler.SESSION_KEY).get()).isSameAs(session);
    }

    @Test
    void cleanStartTakesOverExistingConnection() {
        connect(channel, connect("client-1", "alice", "secret", false));
        channel.readOutbound();
        Session previous = channel.attr(AuthenticationHandler.SESSION_KEY).get();
        EmbeddedChannel replacement = newChannel(Runnable::run);

        connect(replacement, connect("client-1", "alice", "secret", true));

        MqttConnAckVariableHeader header =
                (MqttConnAckVariableHeader) ((MqttMessage) replacement.readOutbound()).variableHeader();
        assertThat(header.isSessionPresent()).isFalse();
        assertThat(channel.isOpen()).isFalse();
        assertThat(sessions.get("client-1")).isNotSameAs(previous);
    }

    private EmbeddedChannel newChannel(Executor authExecutor) {
        EmbeddedChannel created = new EmbeddedChannel(
                new AuthenticationHandler(userStore, rateLimiter, sessions, subscriptions, registry, qos2Handler,
                        authExecutor),
                new MqttConnectionHandler(subscriptions, sessions,
                        new InlineIngressPipeline(new IngressProcessor(subscriptions, qos2Store, wal,
                                new MessageDelivery(qos2Store, registry), registry)),
                        registry, activeConnections));
        channels.add(created);
        return created;
    }

    private void connect(EmbeddedChannel target, MqttMessage message) {
        target.writeInbound(message);
        target.runPendingTasks();
    }

}
