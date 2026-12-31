package dev.j3rrryy.loommq.routing;

import java.util.concurrent.TimeUnit;

import dev.j3rrryy.loommq.broker.routing.SubscriptionRegistry;
import dev.j3rrryy.loommq.wal.BenchmarkSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.channel.embedded.EmbeddedChannel;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
public class SubscriptionRegistryBenchmark {

    @Param({"100", "1000", "5000"})
    public int subscriptions;

    @Param({"exact", "wildcard", "mixed"})
    public String patternMode;

    private SimpleMeterRegistry meterRegistry;
    private SubscriptionRegistry registry;
    private EmbeddedChannel sharedChannel;
    private EmbeddedChannel opChannel;
    private String topic;

    @Setup(Level.Trial)
    public void setup() {
        BenchmarkSupport.silenceLogging();
        meterRegistry = new SimpleMeterRegistry();
        registry = new SubscriptionRegistry(meterRegistry);
        sharedChannel = new EmbeddedChannel();
        opChannel = new EmbeddedChannel();
        for (int i = 0; i < subscriptions; i++) {
            String filter = switch (patternMode) {
                case "exact" -> "a/" + i + "/c/7/e";
                case "wildcard" -> "a/" + i + "/c/+/e";
                case "mixed" -> i % 2 == 0 ? "a/" + i + "/c/7/e" : "a/+/c/" + i + "/e";
                default -> throw new IllegalArgumentException(patternMode);
            };
            registry.subscribe(sharedChannel, filter, 1, null);
        }
        topic = "a/42/c/7/e";
        registry.subscribe(opChannel, "bench/filter/0", 1, null);
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        var _ = sharedChannel.finishAndReleaseAll();
        var _ = opChannel.finishAndReleaseAll();
        meterRegistry.close();
    }

    @Benchmark
    public void findTargets(Blackhole bh) {
        bh.consume(registry.findTargets(topic, 1));
    }

    @Benchmark
    public void subscribeExisting(Blackhole bh) {
        registry.subscribe(opChannel, "bench/filter/0", 1, null);
        bh.consume(opChannel);
    }

    @Benchmark
    public void subscribeUnsubscribe(Blackhole bh) {
        registry.subscribe(opChannel, "bench/filter/1", 1, null);
        registry.unsubscribe(opChannel, "bench/filter/1");
        bh.consume(opChannel);
    }

}
