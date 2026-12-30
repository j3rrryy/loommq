package dev.j3rrryy.loommq.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ConfigLoaderTest {

    @TempDir
    private Path tempDir;

    @Test
    void returnsDefaultsWhenFileIsMissing() {
        Config config = new ConfigLoader().load(tempDir.resolve("missing.yaml"));

        assertThat(config).isEqualTo(Config.defaults());
    }

    @Test
    void returnsDefaultsWhenPathIsNull() {
        assertThat(new ConfigLoader().load(null)).isEqualTo(Config.defaults());
    }

    @Test
    void returnsDefaultsWhenFileIsEmpty() throws IOException {
        Path path = tempDir.resolve("config.yaml");
        Files.writeString(path, "");

        assertThat(new ConfigLoader().load(path)).isEqualTo(Config.defaults());
    }

    @Test
    void mergesPartialConfigWithDefaults() throws IOException {
        Path path = tempDir.resolve("config.yaml");
        Files.writeString(path, """
                host: "127.0.0.1"
                port: 1884
                """);

        Config config = new ConfigLoader().load(path);

        assertThat(config.host()).isEqualTo("127.0.0.1");
        assertThat(config.port()).isEqualTo(1884);
        assertThat(config.metricsPort()).isEqualTo(Config.defaults().metricsPort());
        assertThat(config.usersFile()).isEqualTo(Config.defaults().usersFile());
        assertThat(config.walFile()).isEqualTo(Config.defaults().walFile());
        assertThat(config.rateLimit()).isEqualTo(Config.defaults().rateLimit());
    }

    @Test
    void mergesPartialRateLimitWithDefaults() throws IOException {
        Path path = tempDir.resolve("config.yaml");
        Files.writeString(path, """
                rateLimit:
                  maxAttempts: 10
                """);

        Config config = new ConfigLoader().load(path);

        assertThat(config.rateLimit()).isEqualTo(new Config.RateLimitConfig(10, 60, 300));
    }

    @Test
    void readsFullConfig() throws IOException {
        Path path = tempDir.resolve("config.yaml");
        Files.writeString(path, """
                host: "127.0.0.1"
                port: 1884
                metricsPort: 9090
                usersFile: "custom-users.yaml"
                walFile: "custom-wal.log"
                rateLimit:
                  maxAttempts: 10
                  windowSeconds: 30
                  banSeconds: 120
                """);

        Config config = new ConfigLoader().load(path);

        assertThat(config.host()).isEqualTo("127.0.0.1");
        assertThat(config.port()).isEqualTo(1884);
        assertThat(config.metricsPort()).isEqualTo(9090);
        assertThat(config.usersFile()).isEqualTo(Path.of("custom-users.yaml"));
        assertThat(config.walFile()).isEqualTo(Path.of("custom-wal.log"));
        assertThat(config.rateLimit()).isEqualTo(new Config.RateLimitConfig(10, 30, 120));
    }

    @Test
    void rejectsInvalidYaml() throws IOException {
        Path path = tempDir.resolve("config.yaml");
        Files.writeString(path, "port: [");

        assertThatThrownBy(() -> new ConfigLoader().load(path))
                .isInstanceOf(IllegalStateException.class);
    }

}
