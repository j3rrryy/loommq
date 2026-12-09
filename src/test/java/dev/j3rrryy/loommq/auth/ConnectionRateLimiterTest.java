package dev.j3rrryy.loommq.auth;

import static org.assertj.core.api.Assertions.assertThat;

import dev.j3rrryy.loommq.config.Config;
import org.junit.jupiter.api.Test;

class ConnectionRateLimiterTest {

    @Test
    void allowsAttemptsBelowLimit() {
        try (ConnectionRateLimiter limiter = new ConnectionRateLimiter(
                new Config.RateLimitConfig(2, 60, 300))) {
            assertThat(limiter.isAllowed("1.2.3.4")).isTrue();
            limiter.recordFailure("1.2.3.4");
            assertThat(limiter.isAllowed("1.2.3.4")).isTrue();
        }
    }

    @Test
    void bansAfterLimitAndResetsOnSuccess() {
        try (ConnectionRateLimiter limiter = new ConnectionRateLimiter(
                new Config.RateLimitConfig(2, 60, 300))) {
            limiter.recordFailure("1.2.3.4");
            limiter.recordFailure("1.2.3.4");

            assertThat(limiter.isAllowed("1.2.3.4")).isFalse();
            limiter.recordSuccess("1.2.3.4");
            assertThat(limiter.isAllowed("1.2.3.4")).isTrue();
        }
    }

    @Test
    void keepsIpsIndependent() {
        try (ConnectionRateLimiter limiter = new ConnectionRateLimiter(
                new Config.RateLimitConfig(1, 60, 300))) {
            limiter.recordFailure("1.2.3.4");

            assertThat(limiter.isAllowed("1.2.3.4")).isFalse();
            assertThat(limiter.isAllowed("5.6.7.8")).isTrue();
        }
    }

    @Test
    void banExpiresAfterConfiguredTime() throws InterruptedException {
        try (ConnectionRateLimiter limiter = new ConnectionRateLimiter(
                new Config.RateLimitConfig(1, 1, 1))) {
            limiter.recordFailure("1.2.3.4");
            assertThat(limiter.isAllowed("1.2.3.4")).isFalse();

            Thread.sleep(1100);

            assertThat(limiter.isAllowed("1.2.3.4")).isTrue();
        }
    }

}
