package dev.j3rrryy.loommq.delivery;

import java.util.concurrent.TimeUnit;

import dev.j3rrryy.loommq.auth.AuthenticationHandler;
import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.server.handler.MessageDelivery;
import dev.j3rrryy.loommq.server.handler.Qos2StateStore;
import dev.j3rrryy.loommq.wal.BenchmarkSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.ReferenceCounted;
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
public class MessageDeliveryBenchmark {

    private static final String TOPIC = "bench/topic";

    @Param({"0", "1"})
    public int qos;

    private SimpleMeterRegistry meterRegistry;
    private EmbeddedChannel channel;
    private MessageDelivery delivery;
    private ByteBuf payload;

    @Setup(Level.Trial)
    public void setup() {
        BenchmarkSupport.silenceLogging();
        meterRegistry = new SimpleMeterRegistry();
        Qos2StateStore store = new Qos2StateStore(new BenchmarkSupport.NoopWal());
        delivery = new MessageDelivery(store, meterRegistry);
        channel = new EmbeddedChannel();
        if (qos > 0) {
            Session session = new Session("bench-client", 0, Integer.MAX_VALUE);
            channel.attr(AuthenticationHandler.SESSION_KEY).set(session);
        }
        payload = Unpooled.wrappedBuffer(new byte[256]);
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        var _ = channel.finishAndReleaseAll();
        var _ = payload.release();
        meterRegistry.close();
    }

    @Benchmark
    public void deliver(Blackhole bh) {
        delivery.deliver(channel, TOPIC, qos, false, payload);
        Object outbound = channel.readOutbound();
        if (outbound instanceof ReferenceCounted rc) {
            var _ = rc.release();
        }
        bh.consume(outbound);
    }

}
