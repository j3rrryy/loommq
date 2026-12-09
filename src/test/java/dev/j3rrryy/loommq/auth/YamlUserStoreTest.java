package dev.j3rrryy.loommq.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

import com.password4j.Argon2Function;
import com.password4j.Password;
import com.password4j.types.Argon2;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class YamlUserStoreTest {

    @TempDir
    private Path tempDir;

    @Test
    void authenticatesPlaintextPasswordAndHashesIt() throws IOException {
        Path users = writeUsers("""
                users:
                  - username: alice
                    password: secret
                    permissions:
                      - action: all
                        topic: "#"
                """);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();

        YamlUserStore store = new YamlUserStore(users, registry);
        Optional<User> user = store.authenticate("alice", "secret");

        assertThat(user).isPresent();
        assertThat(user.get().passwordHash()).startsWith("$argon2");
        assertThat(user.get().canPublish("any/topic")).isTrue();
        assertThat(user.get().canSubscribe("any/topic")).isTrue();
        assertThat(registry.counter("loommq.auth.failures").count()).isZero();
    }

    @Test
    void rejectsWrongPasswordAndUnknownUser() throws IOException {
        Path users = writeUsers("""
                users:
                  - username: alice
                    password: secret
                    permissions:
                      - action: publish
                        topic: "orders/#"
                """);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        YamlUserStore store = new YamlUserStore(users, registry);

        assertThat(store.authenticate("alice", "wrong")).isEmpty();
        assertThat(store.authenticate("unknown", "secret")).isEmpty();
        assertThat(store.authenticate(null, "secret")).isEmpty();
        assertThat(store.authenticate("alice", null)).isEmpty();
        assertThat(registry.counter("loommq.auth.failures").count()).isEqualTo(2.0);
    }

    @Test
    void acceptsPreHashedPassword() throws IOException {
        String hash = Password.hash("secret")
                .addRandomSalt(16)
                .with(Argon2Function.getInstance(19456, 2, 1, 32, Argon2.ID))
                .getResult();
        Path users = writeUsers("""
                users:
                  - username: alice
                    password: "%s"
                    permissions:
                      - action: subscribe
                        topic: "events/+"
                """.formatted(hash));
        SimpleMeterRegistry registry = new SimpleMeterRegistry();

        YamlUserStore store = new YamlUserStore(users, registry);
        Optional<User> user = store.authenticate("alice", "secret");

        assertThat(user).isPresent();
        assertThat(user.get().passwordHash()).isEqualTo(hash);
        assertThat(user.get().canSubscribe("events/created")).isTrue();
        assertThat(user.get().canPublish("events/created")).isFalse();
    }

    @Test
    void supportsMissingPermissionsAndActionAliases() throws IOException {
        Path users = writeUsers("""
                users:
                  - username: alice
                    password: secret
                  - username: bob
                    password: secret
                    permissions:
                      - action: "*"
                        topic: "bob/#"
                """);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        YamlUserStore store = new YamlUserStore(users, registry);

        User alice = store.authenticate("alice", "secret").orElseThrow();
        User bob = store.authenticate("bob", "secret").orElseThrow();

        assertThat(alice.canPublish("any/topic")).isFalse();
        assertThat(alice.canSubscribe("any/topic")).isFalse();
        assertThat(bob.canPublish("bob/topic")).isTrue();
        assertThat(bob.canSubscribe("bob/topic")).isTrue();
    }

    @Test
    void rejectsInvalidAction() throws IOException {
        Path users = writeUsers("""
                users:
                  - username: alice
                    password: secret
                    permissions:
                      - action: invalid
                        topic: "#"
                """);

        assertThatThrownBy(() -> new YamlUserStore(users, new SimpleMeterRegistry()))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void rejectsDuplicateUsernames() throws IOException {
        Path users = writeUsers("""
                users:
                  - username: alice
                    password: secret
                  - username: alice
                    password: secret
                """);

        assertThatThrownBy(() -> new YamlUserStore(users, new SimpleMeterRegistry()))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void rejectsInvalidYaml() throws IOException {
        Path users = writeUsers("users: [");

        assertThatThrownBy(() -> new YamlUserStore(users, new SimpleMeterRegistry()))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void requiresBootstrapPasswordWhenFileIsMissing() {
        Assumptions.assumeTrue(System.getenv("LOOMMQ_BOOTSTRAP_ADMIN_PASSWORD") == null);
        Path missing = tempDir.resolve("missing.yaml");

        assertThatThrownBy(() -> new YamlUserStore(missing, new SimpleMeterRegistry()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("LOOMMQ_BOOTSTRAP_ADMIN_PASSWORD");
    }

    @Test
    void requiresBootstrapPasswordWhenFileIsEmpty() throws IOException {
        Assumptions.assumeTrue(System.getenv("LOOMMQ_BOOTSTRAP_ADMIN_PASSWORD") == null);
        Path empty = writeUsers("");

        assertThatThrownBy(() -> new YamlUserStore(empty, new SimpleMeterRegistry()))
                .isInstanceOf(IllegalStateException.class);
    }

    private Path writeUsers(String content) throws IOException {
        Path path = tempDir.resolve("users.yaml");
        Files.writeString(path, content);
        return path;
    }

}
