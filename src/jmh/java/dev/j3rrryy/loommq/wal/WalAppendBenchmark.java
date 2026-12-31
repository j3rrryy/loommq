package dev.j3rrryy.loommq.wal;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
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
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 5, time = 100, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 5, time = 100, timeUnit = TimeUnit.MILLISECONDS)
@Fork(value = 1, jvmArgsAppend = {"-XX:+UseZGC"})
@Threads(1)
public class WalAppendBenchmark {

    @Param({"64", "256", "1024", "4096"})
    public int payloadSize;

    private Path path;
    private SimpleMeterRegistry registry;
    private FileWal wal;
    private byte[] record;

    @Setup(Level.Iteration)
    public void setup() throws IOException {
        BenchmarkSupport.silenceLogging();
        path = BenchmarkSupport.createTempWalPath("loommq-wal-append-");
        registry = new SimpleMeterRegistry();
        wal = new FileWal(path, registry);
        record = BenchmarkSupport.buildRecord(payloadSize);
    }

    @TearDown(Level.Iteration)
    public void tearDown() throws IOException {
        wal.close();
        registry.close();
        var _ = Files.deleteIfExists(path);
    }

    @Benchmark
    public void appendRecord() {
        wal.append(record);
    }

}
