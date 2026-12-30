package dev.j3rrryy.loommq.config;

import java.nio.file.Files;
import java.nio.file.Path;

import dev.j3rrryy.loommq.config.Config.RateLimitConfig;
import tools.jackson.dataformat.yaml.YAMLMapper;

public final class ConfigLoader {

    private static final YAMLMapper YAML = YAMLMapper.builder().build();

    private static int orDefault(int value, int defaultValue) {
        return value != 0 ? value : defaultValue;
    }

    private static RateLimitConfig mergeWithDefaults(RateLimitConfig parsed) {
        RateLimitConfig defaults = Config.defaults().rateLimit();
        if (parsed == null) {
            return defaults;
        }
        return new RateLimitConfig(
                orDefault(parsed.maxAttempts(), defaults.maxAttempts()),
                orDefault(parsed.windowSeconds(), defaults.windowSeconds()),
                orDefault(parsed.banSeconds(), defaults.banSeconds())
        );
    }

    private static Config mergeWithDefaults(Config parsed) {
        Config defaults = Config.defaults();
        return new Config(
                parsed.host() != null ? parsed.host() : defaults.host(),
                orDefault(parsed.port(), defaults.port()),
                orDefault(parsed.metricsPort(), defaults.metricsPort()),
                parsed.usersFile() != null ? parsed.usersFile() : defaults.usersFile(),
                parsed.walFile() != null ? parsed.walFile() : defaults.walFile(),
                mergeWithDefaults(parsed.rateLimit())
        );
    }

    public Config load(Path configPath) {
        if (configPath == null || !Files.isRegularFile(configPath)) {
            return Config.defaults();
        }
        try {
            if (Files.size(configPath) == 0) {
                return Config.defaults();
            }
            return mergeWithDefaults(YAML.readValue(configPath.toFile(), Config.class));
        } catch (Exception e) {
            throw new IllegalStateException("Failed to load config from " + configPath, e);
        }
    }

}
