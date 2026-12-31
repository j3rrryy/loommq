package dev.j3rrryy.loommq.e2e;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;

import com.hivemq.client.mqtt.MqttClient;
import com.hivemq.client.mqtt.datatypes.MqttQos;
import com.hivemq.client.mqtt.mqtt5.Mqtt5AsyncClient;
import com.hivemq.client.mqtt.mqtt5.message.publish.Mqtt5PublishResult;

public final class BrokerE2ELoadTest {

    private static final String TOPIC = "bench/topic";
    private static final String FILTER = "bench/#";

    private final String host;
    private final int port;
    private final String username;
    private final String password;
    private final int qos;
    private final int publishers;
    private final int subscribers;
    private final int payloadSize;
    private final int warmupSeconds;
    private final int durationSeconds;
    private final int maxInflight;

    private final LongAdder published = new LongAdder();
    private final LongAdder delivered = new LongAdder();
    private final LongAdder totalLatencyNanos = new LongAdder();
    private final LongAccumulator maxLatencyNanos = new LongAccumulator(Long::max, 0L);
    private final AtomicLong receivedCount = new AtomicLong();
    private final AtomicBoolean measuring = new AtomicBoolean();
    private volatile long measurementStartNanos;

    private BrokerE2ELoadTest(String[] args) {
        String hostArg = "localhost";
        int portArg = 1883;
        String userArg = "admin";
        String passArg = "admin";
        int qosArg = 0;
        int pubArg = 1;
        int subArg = 1;
        int payloadArg = 256;
        int warmupArg = 10;
        int durationArg = 30;
        int inflightArg = 1024;

        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            switch (arg) {
                case "--host" -> hostArg = args[++i];
                case "--port" -> portArg = Integer.parseInt(args[++i]);
                case "--username" -> userArg = args[++i];
                case "--password" -> passArg = args[++i];
                case "--qos" -> qosArg = Integer.parseInt(args[++i]);
                case "--publishers" -> pubArg = Integer.parseInt(args[++i]);
                case "--subscribers" -> subArg = Integer.parseInt(args[++i]);
                case "--payload" -> payloadArg = Integer.parseInt(args[++i]);
                case "--warmup" -> warmupArg = Integer.parseInt(args[++i]);
                case "--duration" -> durationArg = Integer.parseInt(args[++i]);
                case "--inflight" -> inflightArg = Integer.parseInt(args[++i]);
                default -> throw new IllegalArgumentException("Unknown argument: " + arg);
            }
        }

        this.host = hostArg;
        this.port = portArg;
        this.username = userArg;
        this.password = passArg;
        this.qos = qosArg;
        this.publishers = pubArg;
        this.subscribers = subArg;
        this.payloadSize = payloadArg;
        this.warmupSeconds = warmupArg;
        this.durationSeconds = durationArg;
        this.maxInflight = inflightArg;
    }

    static void main(String[] args) throws Exception {
        new BrokerE2ELoadTest(args).run();
    }

    private void run() throws Exception {
        if (payloadSize < Long.BYTES) {
            throw new IllegalArgumentException("Payload must be at least 8 bytes");
        }
        MqttQos mqttQos = switch (qos) {
            case 0 -> MqttQos.AT_MOST_ONCE;
            case 1 -> MqttQos.AT_LEAST_ONCE;
            case 2 -> MqttQos.EXACTLY_ONCE;
            default -> throw new IllegalArgumentException("Unsupported QoS: " + qos);
        };

        List<Mqtt5AsyncClient> subscriberClients = new ArrayList<>();
        for (int i = 0; i < subscribers; i++) {
            Mqtt5AsyncClient client = connect("bench-sub-" + i + "-" + UUID.randomUUID());
            client.subscribeWith()
                    .topicFilter(FILTER)
                    .qos(mqttQos)
                    .callback(publish -> onMessage(publish.getPayloadAsBytes()))
                    .send()
                    .join();
            subscriberClients.add(client);
        }

        List<Mqtt5AsyncClient> publisherClients = new ArrayList<>();
        for (int i = 0; i < publishers; i++) {
            publisherClients.add(connect("bench-pub-" + i + "-" + UUID.randomUUID()));
        }

        Semaphore inflight = new Semaphore(maxInflight);
        AtomicBoolean running = new AtomicBoolean(true);
        List<Thread> threads = new ArrayList<>();
        for (Mqtt5AsyncClient client : publisherClients) {
            Thread thread = Thread.ofVirtual().start(() -> publishLoop(client, mqttQos, inflight, running));
            threads.add(thread);
        }

        Thread.sleep(warmupSeconds * 1000L);
        measurementStartNanos = System.nanoTime();
        measuring.set(true);
        long startNanos = measurementStartNanos;
        Thread.sleep(durationSeconds * 1000L);
        running.set(false);
        for (Thread thread : threads) {
            thread.join(5000);
        }
        awaitInflight(inflight);
        measuring.set(false);
        long endNanos = System.nanoTime();

        for (Mqtt5AsyncClient client : publisherClients) {
            client.disconnect().join();
        }
        for (Mqtt5AsyncClient client : subscriberClients) {
            client.disconnect().join();
        }

        double elapsedSeconds = (endNanos - startNanos) / 1_000_000_000.0;
        long publishedCount = published.sum();
        long deliveredCount = delivered.sum();
        long latencyCount = receivedCount.get();
        double avgLatencyMs = latencyCount == 0
                ? 0
                : totalLatencyNanos.sum() / (double) latencyCount / 1_000_000.0;
        double maxLatencyMs = maxLatencyNanos.get() / 1_000_000.0;

        System.out.println("Е2E Load Test Result:");
        System.out.println("host=" + host);
        System.out.println("port=" + port);
        System.out.println("qos=" + qos);
        System.out.println("publishers=" + publishers);
        System.out.println("subscribers=" + subscribers);
        System.out.println("payloadBytes=" + payloadSize);
        System.out.println("warmupSeconds=" + warmupSeconds);
        System.out.println("durationSeconds=" + durationSeconds);
        System.out.println("maxInflight=" + maxInflight);
        System.out.println("elapsedSeconds=" + String.format(Locale.ROOT, "%.3f", elapsedSeconds));
        System.out.println("published=" + publishedCount);
        System.out.println("delivered=" + deliveredCount);
        System.out.println("publishedOps=" + String.format(Locale.ROOT, "%.1f", publishedCount / elapsedSeconds));
        System.out.println("deliveredOps=" + String.format(Locale.ROOT, "%.1f", deliveredCount / elapsedSeconds));
        System.out.println("avgLatencyMs=" + String.format(Locale.ROOT, "%.3f", avgLatencyMs));
        System.out.println("maxLatencyMs=" + String.format(Locale.ROOT, "%.3f", maxLatencyMs));
    }

    private Mqtt5AsyncClient connect(String clientId) {
        Mqtt5AsyncClient client = MqttClient.builder()
                .useMqttVersion5()
                .identifier(clientId)
                .serverHost(host)
                .serverPort(port)
                .buildAsync();
        var connectBuilder = client.connectWith().cleanStart(true);
        if (username != null) {
            var authBuilder = connectBuilder.simpleAuth().username(username);
            if (password != null) {
                var _ = authBuilder.password(password.getBytes(StandardCharsets.UTF_8));
            }
            connectBuilder = authBuilder.applySimpleAuth();
        }
        connectBuilder.send().join();
        return client;
    }

    private void publishLoop(Mqtt5AsyncClient client, MqttQos mqttQos, Semaphore inflight, AtomicBoolean running) {
        while (running.get()) {
            boolean acquired;
            try {
                acquired = inflight.tryAcquire(100, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (!acquired) {
                continue;
            }
            if (!running.get()) {
                inflight.release();
                return;
            }
            byte[] payload = new byte[payloadSize];
            ByteBuffer.wrap(payload).putLong(System.nanoTime());
            try {
                CompletableFuture<Mqtt5PublishResult> future = client.publishWith()
                        .topic(TOPIC)
                        .qos(mqttQos)
                        .payload(payload)
                        .send();
                var _ = future.whenComplete((_, _) -> inflight.release());
                if (measuring.get()) {
                    published.increment();
                }
            } catch (RuntimeException e) {
                inflight.release();
            }
        }
    }

    private void onMessage(byte[] payload) {
        if (!measuring.get()) {
            return;
        }
        long sentAt = ByteBuffer.wrap(payload, 0, Long.BYTES).getLong();
        if (sentAt < measurementStartNanos) {
            return;
        }
        delivered.increment();
        receivedCount.incrementAndGet();
        long latency = System.nanoTime() - sentAt;
        totalLatencyNanos.add(latency);
        maxLatencyNanos.accumulate(latency);
    }

    @SuppressWarnings("BusyWait")
    private void awaitInflight(Semaphore inflight) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (inflight.availablePermits() < maxInflight && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
    }

}
