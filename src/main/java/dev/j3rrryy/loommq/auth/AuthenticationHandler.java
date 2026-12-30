package dev.j3rrryy.loommq.auth;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;

import dev.j3rrryy.loommq.broker.routing.SubscriptionRegistry;
import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.broker.session.SessionRegistry;
import dev.j3rrryy.loommq.broker.session.WillMessage;
import dev.j3rrryy.loommq.broker.topic.TopicFilterValidator;
import dev.j3rrryy.loommq.server.NetworkUtils;
import dev.j3rrryy.loommq.server.handler.Qos2Handler;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttMessage;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttVersion;
import io.netty.util.AttributeKey;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public final class AuthenticationHandler extends SimpleChannelInboundHandler<MqttMessage> {

    public static final AttributeKey<User> USER_KEY = AttributeKey.valueOf("loommq.user");
    public static final AttributeKey<Session> SESSION_KEY = AttributeKey.valueOf("loommq.session");

    private final UserStore userStore;
    private final ConnectionRateLimiter rateLimiter;
    private final SessionRegistry sessionRegistry;
    private final SubscriptionRegistry subscriptionRegistry;
    private final Qos2Handler qos2Handler;
    private final Executor authExecutor;
    private final Counter rateLimitedCounter;

    public AuthenticationHandler(UserStore userStore, ConnectionRateLimiter rateLimiter,
                                 SessionRegistry sessionRegistry, SubscriptionRegistry subscriptionRegistry,
                                 MeterRegistry meterRegistry, Qos2Handler qos2Handler) {
        this(userStore, rateLimiter, sessionRegistry, subscriptionRegistry, meterRegistry, qos2Handler,
                Executors.newVirtualThreadPerTaskExecutor());
    }

    public AuthenticationHandler(UserStore userStore, ConnectionRateLimiter rateLimiter,
                                 SessionRegistry sessionRegistry, SubscriptionRegistry subscriptionRegistry,
                                 MeterRegistry meterRegistry, Qos2Handler qos2Handler, Executor authExecutor) {
        this.userStore = userStore;
        this.rateLimiter = rateLimiter;
        this.sessionRegistry = sessionRegistry;
        this.subscriptionRegistry = subscriptionRegistry;
        this.qos2Handler = qos2Handler;
        this.authExecutor = authExecutor;
        this.rateLimitedCounter = Counter.builder("loommq.auth.rate_limited").register(meterRegistry);
    }

    private static int intProperty(MqttProperties properties, int propertyId) {
        if (properties == null) {
            return 0;
        }
        MqttProperties.IntegerProperty property =
                (MqttProperties.IntegerProperty) properties.getProperty(propertyId);
        return property == null ? 0 : property.value();
    }

    private static void storeWill(ChannelHandlerContext ctx, MqttConnectMessage connect) {
        if (!connect.variableHeader().isWillFlag()) {
            return;
        }
        ctx.channel().attr(WillMessage.WILL_KEY).set(new WillMessage(
                connect.payload().willTopic(),
                Unpooled.wrappedBuffer(connect.payload().willMessageInBytes()),
                connect.variableHeader().willQos(),
                connect.variableHeader().isWillRetain()
        ));
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, MqttMessage msg) {
        if (msg.fixedHeader().messageType() != MqttMessageType.CONNECT) {
            log.warn("Closing connection from {} that sent {} before CONNECT",
                    NetworkUtils.remoteAddress(ctx.channel()), msg.fixedHeader().messageType());
            var _ = ctx.close();
            return;
        }

        MqttConnectMessage connect = (MqttConnectMessage) msg;
        String ip = NetworkUtils.ip(ctx.channel());
        if (!rateLimiter.isAllowed(ip)) {
            rateLimitedCounter.increment();
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_BUSY);
            return;
        }

        if (connect.variableHeader().version() != MqttVersion.MQTT_5.protocolLevel()) {
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_UNACCEPTABLE_PROTOCOL_VERSION);
            return;
        }

        String clientId = connect.payload().clientIdentifier();
        if (clientId == null || clientId.isBlank()) {
            if (!connect.variableHeader().isCleanSession()) {
                reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID);
                return;
            }
            clientId = "auto-" + UUID.randomUUID();
        }

        byte[] passwordBytes = connect.payload().passwordInBytes();
        String password = passwordBytes == null ? null : new String(passwordBytes, StandardCharsets.UTF_8);
        authenticate(ctx, connect, clientId, connect.payload().userName(), password, ip);
    }

    @SuppressWarnings("resource")
    private void authenticate(ChannelHandlerContext ctx, MqttConnectMessage connect, String clientId,
                              String username, String password, String ip) {
        authExecutor.execute(() -> {
            User user = userStore.authenticate(username, password).orElse(null);
            ctx.channel().eventLoop().execute(() -> onAuthenticated(ctx, connect, clientId, ip, user));
        });
    }

    private void onAuthenticated(ChannelHandlerContext ctx, MqttConnectMessage connect, String clientId,
                                 String ip, User user) {
        if (user == null) {
            rateLimiter.recordFailure(ip);
            reject(ctx, MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD);
            return;
        }
        rateLimiter.recordSuccess(ip);
        if (!ctx.channel().isOpen()) {
            return;
        }

        Session existing = sessionRegistry.get(clientId);
        boolean cleanStart = connect.variableHeader().isCleanSession();
        boolean sessionPresent = !cleanStart && existing != null;
        Session session = sessionPresent
                ? resumeSession(ctx, connect, existing)
                : startSession(ctx, connect, clientId);

        ctx.channel().attr(USER_KEY).set(user);
        ctx.channel().attr(SESSION_KEY).set(session);
        storeWill(ctx, connect);
        log.info("Authenticated user={} clientId={} from {}", user.username(),
                clientId, NetworkUtils.remoteAddress(ctx.channel()));

        MqttProperties connAckProps = MqttProperties.NO_PROPERTIES;
        if (!clientId.equals(connect.payload().clientIdentifier())) {
            connAckProps = new MqttProperties();
            connAckProps.add(new MqttProperties.StringProperty(MqttProperties.ASSIGNED_CLIENT_IDENTIFIER, clientId));
        }
        MqttMessage connAck = MqttMessageBuilders.connAck()
                .returnCode(MqttConnectReturnCode.CONNECTION_ACCEPTED)
                .sessionPresent(sessionPresent)
                .properties(connAckProps)
                .build();
        var _ = ctx.writeAndFlush(connAck);
        if (sessionPresent) {
            qos2Handler.retransmit(ctx, clientId);
        }
        ctx.pipeline().remove(this);
    }

    private Session resumeSession(ChannelHandlerContext ctx, MqttConnectMessage connect, Session session) {
        session.resetForReconnect(intProperty(connect.variableHeader().properties(),
                MqttProperties.RECEIVE_MAXIMUM));
        for (var entry : session.subscriptions().entrySet()) {
            subscriptionRegistry.subscribe(ctx.channel(), entry.getKey(), entry.getValue(),
                    TopicFilterValidator.shareGroup(entry.getKey()));
        }
        takeOver(ctx, session.attach(ctx.channel()));
        return session;
    }

    private Session startSession(ChannelHandlerContext ctx, MqttConnectMessage connect, String clientId) {
        Session previous = sessionRegistry.get(clientId);
        sessionRegistry.remove(clientId);
        qos2Handler.clear(clientId);
        Session session = new Session(clientId,
                intProperty(connect.variableHeader().properties(), MqttProperties.SESSION_EXPIRY_INTERVAL),
                intProperty(connect.variableHeader().properties(), MqttProperties.RECEIVE_MAXIMUM));
        takeOver(ctx, previous != null ? previous.channel() : null);
        session.attach(ctx.channel());
        sessionRegistry.put(session);
        return session;
    }

    private void takeOver(ChannelHandlerContext ctx, Channel previous) {
        if (previous == null) {
            return;
        }
        previous.attr(SESSION_KEY).getAndSet(null);
        WillMessage will = previous.attr(WillMessage.WILL_KEY).getAndSet(null);
        if (will != null) {
            will.payload().release();
        }
        log.info("Client {} took over an existing connection", NetworkUtils.remoteAddress(ctx.channel()));
        MqttMessage disconnect = MqttMessageBuilders.disconnect()
                .reasonCode(MqttReasonCodes.Disconnect.SESSION_TAKEN_OVER.byteValue())
                .build();
        var _ = previous.writeAndFlush(disconnect).addListener(ChannelFutureListener.CLOSE);
    }

    private void reject(ChannelHandlerContext ctx, MqttConnectReturnCode code) {
        log.warn("Rejected CONNECT from {}: {}", NetworkUtils.remoteAddress(ctx.channel()), code);
        MqttMessage connAck = MqttMessageBuilders.connAck()
                .returnCode(code)
                .sessionPresent(false)
                .build();
        var _ = ctx.writeAndFlush(connAck).addListener(ChannelFutureListener.CLOSE);
    }

}
