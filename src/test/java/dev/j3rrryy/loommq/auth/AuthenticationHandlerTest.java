package dev.j3rrryy.loommq.auth;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import dev.j3rrryy.loommq.broker.routing.SubscriptionRegistry;
import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.broker.session.SessionRegistry;
import dev.j3rrryy.loommq.broker.session.WillMessage;
import dev.j3rrryy.loommq.broker.wal.Qos2Record;
import dev.j3rrryy.loommq.config.Config;
import dev.j3rrryy.loommq.server.handler.Qos2Handler;
import dev.j3rrryy.loommq.server.handler.Qos2StateStore;
import dev.j3rrryy.loommq.support.InMemoryWal;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttConnAckVariableHeader;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AuthenticationHandlerTest {

    @TempDir
    private Path tempDir;

    private SimpleMeterRegistry registry;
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

    @BeforeEach
    void setUp() throws IOException {
        registry = new SimpleMeterRegistry();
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
        qos2Handler = new Qos2Handler(qos2Store);
        channel = newChannel();
    }

    @AfterEach
    void tearDown() {
        channel.finishAndReleaseAll();
        rateLimiter.close();
        registry.close();
    }

    @Test
    void acceptsValidConnect() {
        channel.writeInbound(connect("client-1", "alice", "secret", true));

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
        channel.writeInbound(MqttMessageBuilders.connect()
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
        channel.writeInbound(connect("client-1", "alice", "wrong", true));

        assertThat(connAckCode(channel))
                .isEqualTo(MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD);
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void rejectsRateLimitedConnect() {
        rateLimiter.recordFailure("unknown");
        rateLimiter.recordFailure("unknown");
        rateLimiter.recordFailure("unknown");

        channel.writeInbound(connect("client-1", "alice", "secret", true));

        assertThat(connAckCode(channel)).isEqualTo(MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_BUSY);
        assertThat(registry.counter("loommq.auth.rate_limited").count()).isEqualTo(1.0);
    }

    @Test
    void generatesClientIdWhenMissing() {
        channel.writeInbound(connect("", "alice", "secret", true));

        MqttMessage connAck = channel.readOutbound();
        io.netty.handler.codec.mqtt.MqttConnAckVariableHeader header =
                (io.netty.handler.codec.mqtt.MqttConnAckVariableHeader) connAck.variableHeader();
        MqttProperties.StringProperty assigned = (MqttProperties.StringProperty) header.properties()
                .getProperty(MqttProperties.ASSIGNED_CLIENT_IDENTIFIER);
        assertThat(assigned).isNotNull();
        assertThat(assigned.value()).startsWith("auto-");
        assertThat(channel.attr(AuthenticationHandler.SESSION_KEY).get().clientId()).isEqualTo(assigned.value());
    }

    @Test
    void rejectsMissingClientIdWithoutCleanStart() {
        channel.writeInbound(connect("", "alice", "secret", false));

        assertThat(connAckCode(channel))
                .isEqualTo(MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID);
    }

    @Test
    void restoresPersistentSessionAndSubscriptions() {
        Session existing = new Session("client-1", 60, 10, registry);
        existing.addSubscription("test/#", 1);
        sessions.put(existing);

        channel.writeInbound(connect("client-1", "alice", "secret", false));

        MqttMessage connAck = channel.readOutbound();
        MqttConnAckVariableHeader header = (MqttConnAckVariableHeader) connAck.variableHeader();
        assertThat(header.isSessionPresent()).isTrue();
        assertThat(subscriptions.findTargets("test/a", 0)).hasSize(1);
    }

    @Test
    void cleanStartClearsQos2State() {
        qos2Store.registerIncoming("client-1", 5);

        channel.writeInbound(connect("client-1", "alice", "secret", true));

        assertThat(qos2Store.isIncomingPending("client-1", 5)).isFalse();
    }

    @Test
    void retransmitsDuplicatePublishOnSessionRecovery() {
        Session existing = new Session("client-1", 60, 10, registry);
        sessions.put(existing);
        qos2Store.trackOutbound("client-1", 42, new Qos2Record.OutboundMessage("test/a",
                "hello".getBytes(StandardCharsets.UTF_8), false));

        channel.writeInbound(connect("client-1", "alice", "secret", false));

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
        Session existing = new Session("client-1", 60, 10, registry);
        sessions.put(existing);
        qos2Store.trackOutbound("client-1", 43, new Qos2Record.OutboundMessage("test/a",
                "hello".getBytes(StandardCharsets.UTF_8), false));
        qos2Store.acknowledgeOutbound("client-1", 43);

        channel.writeInbound(connect("client-1", "alice", "secret", false));

        channel.readOutbound();
        MqttMessage resent = channel.readOutbound();
        assertThat(resent.fixedHeader().messageType()).isEqualTo(MqttMessageType.PUBREL);
        assertThat(resent.fixedHeader().qosLevel()).isEqualTo(MqttQoS.AT_LEAST_ONCE);
        assertThat(((io.netty.handler.codec.mqtt.MqttMessageIdVariableHeader) resent.variableHeader())
                .messageId()).isEqualTo(43);
        ReferenceCountUtil.release(resent);
    }

    @Test
    void cleanStartDoesNotRetransmitPendingOutbound() {
        qos2Store.trackOutbound("client-1", 44, new Qos2Record.OutboundMessage("test/a",
                "hello".getBytes(StandardCharsets.UTF_8), false));

        channel.writeInbound(connect("client-1", "alice", "secret", true));

        channel.readOutbound();
        Object resent = channel.readOutbound();
        assertThat(resent).isNull();
        assertThat(qos2Store.isOutboundPending("client-1", 44)).isFalse();
    }

    @Test
    void storesWillMessageFromConnect() {
        channel.writeInbound(MqttMessageBuilders.connect()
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
        will.payload().release();
    }

    @Test
    void readsSessionExpiryAndReceiveMaximum() {
        MqttProperties properties = new MqttProperties();
        properties.add(new MqttProperties.IntegerProperty(MqttProperties.SESSION_EXPIRY_INTERVAL, 120));
        properties.add(new MqttProperties.IntegerProperty(MqttProperties.RECEIVE_MAXIMUM, 7));

        channel.writeInbound(MqttMessageBuilders.connect()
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
    void passesThroughNonConnectMessage() {
        MqttMessage ping = new MqttMessage(new MqttFixedHeader(MqttMessageType.PINGREQ, false,
                MqttQoS.AT_MOST_ONCE, false, 0));

        channel.writeInbound(ping);

        MqttMessage inbound = channel.readInbound();
        assertThat(inbound).isSameAs(ping);
    }

    private EmbeddedChannel newChannel() {
        return new EmbeddedChannel(new AuthenticationHandler(userStore, rateLimiter, sessions, subscriptions,
                registry, qos2Handler));
    }

}
