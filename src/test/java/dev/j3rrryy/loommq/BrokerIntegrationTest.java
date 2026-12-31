package dev.j3rrryy.loommq;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import com.hivemq.client.mqtt.MqttGlobalPublishFilter;
import com.hivemq.client.mqtt.datatypes.MqttQos;
import com.hivemq.client.mqtt.datatypes.MqttTopicFilter;
import com.hivemq.client.mqtt.mqtt5.Mqtt5BlockingClient;
import com.hivemq.client.mqtt.mqtt5.Mqtt5Client;
import com.hivemq.client.mqtt.mqtt5.datatypes.Mqtt5UserProperties;
import com.hivemq.client.mqtt.mqtt5.exceptions.Mqtt5PubAckException;
import com.hivemq.client.mqtt.mqtt5.message.publish.Mqtt5Publish;
import com.hivemq.client.mqtt.mqtt5.message.publish.puback.Mqtt5PubAckReasonCode;
import com.hivemq.client.mqtt.mqtt5.message.subscribe.Mqtt5Subscribe;
import com.hivemq.client.mqtt.mqtt5.message.subscribe.Mqtt5Subscription;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttEncoder;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttVersion;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BrokerIntegrationTest {

    private static final String HOST = InetAddress.getLoopbackAddress().getHostAddress();
    private static final String PASSWORD = "secret";
    private static final long TIMEOUT_SECONDS = 10;
    private final List<Mqtt5Client> clients = new ArrayList<>();
    @TempDir
    private Path tempDir;
    private Application broker;
    private int port;
    private int metricsPort;

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static String payloadOf(Mqtt5Publish publish) {
        return new String(publish.getPayloadAsBytes(), UTF_8);
    }

    @SuppressWarnings("BusyWait")
    private static boolean await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        return condition.getAsBoolean();
    }

    private static Mqtt5Publish await(BlockingQueue<Mqtt5Publish> received) throws InterruptedException {
        return received.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    @BeforeEach
    void setUp() throws Exception {
        port = freePort();
        metricsPort = freePort();
        Path users = tempDir.resolve("users.yaml");
        Path config = tempDir.resolve("config.yaml");
        Files.writeString(users, """
                users:
                  - username: alice
                    password: secret
                    permissions:
                      - action: all
                        topic: "#"
                  - username: bob
                    password: secret
                    permissions:
                      - action: subscribe
                        topic: "bob/#"
                """);
        Files.writeString(config, """
                host: "%s"
                port: %d
                metricsPort: %d
                usersFile: "%s"
                walFile: "%s"
                """.formatted(HOST, port, metricsPort, users, tempDir.resolve("wal.log")));
        broker = new Application(config);
        broker.start();
    }

    @AfterEach
    void tearDown() {
        for (Mqtt5Client client : clients) {
            if (client.getState().isConnected()) {
                var _ = client.toAsync().disconnect();
            }
        }
        broker.close();
    }

    private Mqtt5BlockingClient newClient(String clientId) {
        Mqtt5BlockingClient client = Mqtt5Client.builder()
                .identifier(clientId)
                .serverHost(HOST)
                .serverPort(port)
                .buildBlocking();
        clients.add(client);
        return client;
    }

    private Mqtt5Client connect(String clientId, String username, boolean cleanStart) {
        Mqtt5BlockingClient client = newClient(clientId);
        client.connectWith()
                .cleanStart(cleanStart)
                .sessionExpiryInterval(60)
                .simpleAuth()
                .username(username)
                .password(PASSWORD.getBytes(UTF_8))
                .applySimpleAuth()
                .send();
        return client;
    }

    private void subscribe(Mqtt5Client client, String filter, MqttQos qos, BlockingQueue<Mqtt5Publish> received)
            throws Exception {
        client.toAsync().subscribeWith()
                .topicFilter(filter)
                .qos(qos)
                .callback(received::add)
                .send()
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    private void publish(Mqtt5Client client, String topic, MqttQos qos, String payload, boolean retain)
            throws Exception {
        client.toAsync().publishWith()
                .topic(topic)
                .qos(qos)
                .payload(payload.getBytes(UTF_8))
                .retain(retain)
                .send()
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    @Test
    void deliversMessagesAtEveryQosLevel() throws Exception {
        Mqtt5Client publisher = connect("publisher", "alice", true);
        Mqtt5Client subscriber = connect("subscriber", "alice", true);
        BlockingQueue<Mqtt5Publish> received = new LinkedBlockingQueue<>();
        subscribe(subscriber, "test/#", MqttQos.EXACTLY_ONCE, received);

        publish(publisher, "test/a", MqttQos.AT_MOST_ONCE, "qos0", false);
        publish(publisher, "test/a", MqttQos.AT_LEAST_ONCE, "qos1", false);
        publish(publisher, "test/a", MqttQos.EXACTLY_ONCE, "qos2", false);

        for (MqttQos expected : List.of(MqttQos.AT_MOST_ONCE, MqttQos.AT_LEAST_ONCE, MqttQos.EXACTLY_ONCE)) {
            Mqtt5Publish publish = await(received);
            assertThat(publish).isNotNull();
            assertThat(payloadOf(publish)).isEqualTo("qos" + expected.getCode());
            assertThat(publish.getQos()).isEqualTo(expected);
            assertThat(publish.isRetain()).isFalse();
        }
        assertThat(received).isEmpty();
    }

    @Test
    void deliversRetainedMessageToNewSubscriberOnly() throws Exception {
        Mqtt5Client publisher = connect("publisher", "alice", true);
        Mqtt5Client early = connect("early", "alice", true);
        BlockingQueue<Mqtt5Publish> earlyReceived = new LinkedBlockingQueue<>();
        subscribe(early, "state/#", MqttQos.AT_MOST_ONCE, earlyReceived);
        publish(publisher, "state/temperature", MqttQos.AT_MOST_ONCE, "21", true);

        Mqtt5Publish live = await(earlyReceived);
        assertThat(payloadOf(live)).isEqualTo("21");
        assertThat(live.isRetain()).isFalse();

        Mqtt5Client late = connect("late", "alice", true);
        BlockingQueue<Mqtt5Publish> lateReceived = new LinkedBlockingQueue<>();
        subscribe(late, "state/#", MqttQos.AT_MOST_ONCE, lateReceived);

        Mqtt5Publish retained = await(lateReceived);
        assertThat(payloadOf(retained)).isEqualTo("21");
        assertThat(retained.isRetain()).isTrue();

        publish(publisher, "state/temperature", MqttQos.AT_LEAST_ONCE, "", true);
        Mqtt5Client afterClear = connect("after-clear", "alice", true);
        BlockingQueue<Mqtt5Publish> clearedReceived = new LinkedBlockingQueue<>();
        subscribe(afterClear, "state/#", MqttQos.AT_MOST_ONCE, clearedReceived);

        assertThat(clearedReceived.poll(500, TimeUnit.MILLISECONDS)).isNull();
    }

    @Test
    void rejectsUnauthorizedPublish() {
        Mqtt5Client bob = connect("bob", "bob", true);

        assertThatThrownBy(() -> publish(bob, "orders/created", MqttQos.AT_LEAST_ONCE, "no", false))
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOf(Mqtt5PubAckException.class)
                .satisfies(cause -> assertThat(((Mqtt5PubAckException) cause).getMqttMessage().getReasonCode())
                        .isEqualTo(Mqtt5PubAckReasonCode.NOT_AUTHORIZED));
    }

    @Test
    void secondConnectionTakesOverSession() throws Exception {
        Mqtt5Client publisher = connect("publisher", "alice", true);
        Mqtt5Client first = connect("shared-id", "alice", false);
        BlockingQueue<Mqtt5Publish> firstReceived = new LinkedBlockingQueue<>();
        subscribe(first, "test/#", MqttQos.AT_LEAST_ONCE, firstReceived);
        publish(publisher, "test/a", MqttQos.AT_LEAST_ONCE, "before", false);
        assertThat(payloadOf(await(firstReceived))).isEqualTo("before");

        Mqtt5Client second = connect("shared-id", "alice", false);
        assertThat(await(() -> !first.getState().isConnected())).isTrue();
        BlockingQueue<Mqtt5Publish> secondReceived = new LinkedBlockingQueue<>();
        second.toAsync().publishes(MqttGlobalPublishFilter.ALL, secondReceived::add);

        publish(publisher, "test/a", MqttQos.AT_LEAST_ONCE, "after", false);

        Mqtt5Publish publish = await(secondReceived);
        assertThat(publish).isNotNull();
        assertThat(payloadOf(publish)).isEqualTo("after");
        assertThat(firstReceived).isEmpty();
    }

    @Test
    void publishesWillWhenConnectionDrops() throws Exception {
        Mqtt5Client subscriber = connect("subscriber", "alice", true);
        BlockingQueue<Mqtt5Publish> received = new LinkedBlockingQueue<>();
        subscribe(subscriber, "will/#", MqttQos.AT_MOST_ONCE, received);

        dropConnectionWithWill("dying", "will/gone", "bye");

        Mqtt5Publish will = await(received);
        assertThat(will).isNotNull();
        assertThat(payloadOf(will)).isEqualTo("bye");
    }

    @Test
    void doesNotPublishWillAfterCleanDisconnect() throws Exception {
        Mqtt5Client subscriber = connect("subscriber", "alice", true);
        BlockingQueue<Mqtt5Publish> received = new LinkedBlockingQueue<>();
        subscribe(subscriber, "will/#", MqttQos.AT_MOST_ONCE, received);
        Mqtt5BlockingClient dying = newClient("dying");
        dying.connectWith()
                .cleanStart(true)
                .simpleAuth()
                .username("alice")
                .password(PASSWORD.getBytes(UTF_8))
                .applySimpleAuth()
                .willPublish()
                .topic("will/gone")
                .payload("bye".getBytes(UTF_8))
                .applyWillPublish()
                .send();

        dying.toAsync().disconnect().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        assertThat(received.poll(500, TimeUnit.MILLISECONDS)).isNull();
    }

    @Test
    void replaysHistoryFromOffset() throws Exception {
        Mqtt5Client publisher = connect("publisher", "alice", true);
        publish(publisher, "logs/a", MqttQos.AT_MOST_ONCE, "one", false);
        publish(publisher, "logs/a", MqttQos.AT_MOST_ONCE, "two", false);
        publish(publisher, "other/a", MqttQos.AT_MOST_ONCE, "skipped", false);
        publish(publisher, "logs/b", MqttQos.AT_MOST_ONCE, "three", false);
        Mqtt5Client reader = connect("reader", "alice", true);
        BlockingQueue<Mqtt5Publish> received = new LinkedBlockingQueue<>();
        Mqtt5Subscribe replay = Mqtt5Subscribe.builder()
                .addSubscription(Mqtt5Subscription.builder()
                        .topicFilter(MqttTopicFilter.of("logs/#"))
                        .qos(MqttQos.AT_MOST_ONCE)
                        .build())
                .userProperties(Mqtt5UserProperties.builder()
                        .add("replay-from-offset", "0")
                        .build())
                .build();

        reader.toAsync().subscribe(replay, received::add)
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        assertThat(payloadOf(await(received))).isEqualTo("one");
        assertThat(payloadOf(await(received))).isEqualTo("two");
        assertThat(payloadOf(await(received))).isEqualTo("three");
        assertThat(received.poll(500, TimeUnit.MILLISECONDS)).isNull();
    }

    @Test
    void exposesMetricsWithoutPerClientLabels() throws Exception {
        connect("metrics-probe", "alice", true);

        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpResponse<String> response = client.send(
                    HttpRequest.newBuilder(URI.create("http://" + HOST + ":" + metricsPort + "/metrics")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());

            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(response.body()).contains("loommq_sessions_active").contains("loommq_queue_size");
            assertThat(response.body()).doesNotContain("client=\"metrics-probe\"");
        }
    }

    private void dropConnectionWithWill(String clientId, String topic, String payload) throws IOException {
        MqttConnectMessage connect = MqttMessageBuilders.connect()
                .protocolVersion(MqttVersion.MQTT_5)
                .clientId(clientId)
                .cleanSession(true)
                .username("alice")
                .password(PASSWORD.getBytes(UTF_8))
                .willFlag(true)
                .willTopic(topic)
                .willMessage(payload.getBytes(UTF_8))
                .build();
        EmbeddedChannel encoder = new EmbeddedChannel(MqttEncoder.INSTANCE);
        encoder.writeOutbound(connect);
        ByteBuf packet = encoder.readOutbound();
        encoder.finishAndReleaseAll();
        try (Socket socket = new Socket(HOST, port)) {
            socket.setSoTimeout((int) TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
            socket.getOutputStream().write(ByteBufUtil.getBytes(packet));
            packet.release();
            assertThat(socket.getInputStream().read() >> 4).isEqualTo(2);
        }
    }

}
