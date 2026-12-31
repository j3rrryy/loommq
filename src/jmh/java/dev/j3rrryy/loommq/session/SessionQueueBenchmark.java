package dev.j3rrryy.loommq.session;

import java.util.concurrent.TimeUnit;

import dev.j3rrryy.loommq.broker.session.Session;
import dev.j3rrryy.loommq.wal.BenchmarkSupport;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttQoS;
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
public class SessionQueueBenchmark {

    @Param({"sent", "droppedFull"})
    public String mode;

    private Session session;
    private MqttPublishMessage message;

    @Setup(Level.Trial)
    public void setup() {
        BenchmarkSupport.silenceLogging();
        message = MqttMessageBuilders.publish()
                .topicName("bench/topic")
                .qos(MqttQoS.AT_LEAST_ONCE)
                .messageId(1)
                .payload(Unpooled.wrappedBuffer(new byte[256]))
                .build();
        if ("sent".equals(mode)) {
            session = new Session("bench-client", 0, Integer.MAX_VALUE);
        } else {
            session = new Session("bench-client", 0, 1);
            session.acquireInFlightSlot();
            for (int i = 0; i < Session.MAX_PENDING_MESSAGES; i++) {
                session.admit(message);
            }
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        var _ = message.release();
    }

    @Benchmark
    public void admit(Blackhole bh) {
        bh.consume(session.admit(message));
    }

}
