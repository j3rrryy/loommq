package dev.j3rrryy.loommq.routing;

import java.util.concurrent.TimeUnit;

import dev.j3rrryy.loommq.broker.topic.TopicMatcher;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
public class TopicMatcherBenchmark {

    @Param({"a/b/c", "a/+/c", "a/#", "a/b/c/d/e"})
    public String pattern;

    @Param({"a/b/c", "a/b/c/d/e", "a/x/c"})
    public String topic;

    @Benchmark
    public void matches(Blackhole bh) {
        bh.consume(TopicMatcher.matches(pattern, topic));
    }

}
