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
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 2, jvmArgsAppend = {"-XX:+UseZGC"})
@Threads(1)
public class WalRecoveryBenchmark {

    private static final int PAYLOAD_SIZE = 256;

    @Param({"100", "1000", "10000"})
    public int recordCount;

    private Path path;
    private SimpleMeterRegistry registry;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        BenchmarkSupport.silenceLogging();
        path = BenchmarkSupport.createTempWalPath("loommq-wal-recovery-");
        BenchmarkSupport.populateWal(path, recordCount, PAYLOAD_SIZE);
        registry = new SimpleMeterRegistry();
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        registry.close();
        var _ = Files.deleteIfExists(path);
    }

    @Benchmark
    public long recover() {
        try (FileWal wal = new FileWal(path, registry)) {
            return wal.nextOffset();
        }
    }

}
