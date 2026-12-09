package dev.j3rrryy.loommq.server;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.atomic.AtomicBoolean;

import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class MetricsServerTest {

    private PrometheusMeterRegistry registry;
    private AtomicBoolean ready;
    private MetricsServer server;
    private int port;

    @BeforeEach
    void setUp() throws IOException, InterruptedException {
        registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        registry.counter("test.counter").increment();
        ready = new AtomicBoolean(false);
        server = new MetricsServer(registry, ready);
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        server.start("127.0.0.1", port);
    }

    @AfterEach
    void tearDown() {
        server.stop();
        registry.close();
    }

    @Test
    void exposesPrometheusMetrics() throws IOException, InterruptedException {
        HttpResponse<String> response = get("/metrics");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("test_counter_total");
    }

    @Test
    void exposesLivenessAndReadiness() throws IOException, InterruptedException {
        assertThat(get("/health/live").statusCode()).isEqualTo(200);
        assertThat(get("/health/ready").statusCode()).isEqualTo(503);

        ready.set(true);

        assertThat(get("/health/ready").statusCode()).isEqualTo(200);
    }

    @Test
    void rejectsUnsupportedMethods() throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(uri("/metrics"))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();

        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(405);
        }
    }

    @Test
    void returnsNotFoundForUnknownPath() throws IOException, InterruptedException {
        assertThat(get("/unknown").statusCode()).isEqualTo(404);
    }

    private HttpResponse<String> get(String path) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(uri(path)).GET().build();
        try (HttpClient client = HttpClient.newHttpClient()) {
            return client.send(request, HttpResponse.BodyHandlers.ofString());
        }
    }

    private URI uri(String path) {
        return URI.create("http://127.0.0.1:" + port + path);
    }

}
