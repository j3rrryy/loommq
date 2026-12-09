package dev.j3rrryy.loommq.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;

import org.junit.jupiter.api.Test;

class UserTest {

    @Test
    void grantsAllPermissionsForWildcardRule() {
        User user = new User("user", "hash", List.of(new Permission(Permission.Action.ALL, "#")));

        assertThat(user.canPublish("any/topic")).isTrue();
        assertThat(user.canSubscribe("any/topic")).isTrue();
    }

    @Test
    void grantsOnlyConfiguredActions() {
        User user = new User("user", "hash", List.of(
                new Permission(Permission.Action.PUBLISH, "orders/#"),
                new Permission(Permission.Action.SUBSCRIBE, "events/+/created")));

        assertThat(user.canPublish("orders/created")).isTrue();
        assertThat(user.canPublish("events/created")).isFalse();
        assertThat(user.canSubscribe("events/order/created")).isTrue();
        assertThat(user.canSubscribe("events/order/deleted")).isFalse();
    }

    @Test
    void deniesEverythingWithoutPermissions() {
        User user = new User("user", "hash", List.of());

        assertThat(user.canPublish("any/topic")).isFalse();
        assertThat(user.canSubscribe("any/topic")).isFalse();
    }

    @Test
    void doesNotExposePasswordHashInToString() {
        User user = new User("user", "$argon2id$secret", List.of());

        assertThat(user.toString()).contains("username=user").doesNotContain("$argon2id$secret");
    }

    @Test
    void parsesPermissionActions() {
        assertThat(Permission.Action.parse("publish")).isEqualTo(Permission.Action.PUBLISH);
        assertThat(Permission.Action.parse("subscribe")).isEqualTo(Permission.Action.SUBSCRIBE);
        assertThat(Permission.Action.parse("all")).isEqualTo(Permission.Action.ALL);
        assertThat(Permission.Action.parse("*")).isEqualTo(Permission.Action.ALL);
        assertThat(Permission.Action.parse("PUBLISH")).isEqualTo(Permission.Action.PUBLISH);
        assertThatThrownBy(() -> Permission.Action.parse("unknown"))
                .isInstanceOf(IllegalArgumentException.class);
    }

}
