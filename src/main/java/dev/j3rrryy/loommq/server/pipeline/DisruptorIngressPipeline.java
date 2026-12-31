package dev.j3rrryy.loommq.server.pipeline;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.TimeoutException;
import com.lmax.disruptor.YieldingWaitStrategy;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import io.netty.channel.Channel;

public final class DisruptorIngressPipeline implements IngressPipeline {

    private static final int BUFFER_SIZE = 16384;
    private static final long SHUTDOWN_TIMEOUT_SECONDS = 5;

    private final List<Disruptor<IngressEvent>> disruptors = new ArrayList<>();
    private final List<RingBuffer<IngressEvent>> ringBuffers = new ArrayList<>();

    public DisruptorIngressPipeline(IngressProcessor processor, int shards) {
        int actualShards = Math.max(1, shards);
        for (int i = 0; i < actualShards; i++) {
            Disruptor<IngressEvent> disruptor = new Disruptor<>(IngressEvent::new, BUFFER_SIZE,
                    threadFactory(i), ProducerType.MULTI, new YieldingWaitStrategy());
            disruptor.handleEventsWith((event, _, _) -> processor.process(event));
            disruptors.add(disruptor);
            ringBuffers.add(disruptor.start());
        }
    }

    private static ThreadFactory threadFactory(int index) {
        return runnable -> {
            Thread thread = new Thread(runnable, "loommq-ingress-" + index);
            thread.setDaemon(true);
            return thread;
        };
    }

    @Override
    @SuppressWarnings("checkstyle:ParameterNumber")
    public boolean submit(IngressEvent.Kind kind, Channel channel, String clientId, String topic, byte[] payload,
                          int qos, int packetId, boolean retain, long expiryTime, byte reasonCode) {
        RingBuffer<IngressEvent> ringBuffer =
                ringBuffers.get(Math.floorMod(clientId.hashCode(), ringBuffers.size()));
        return ringBuffer.tryPublishEvent((event, _) ->
                event.set(kind, channel, clientId, topic, payload, qos, packetId, retain, expiryTime, reasonCode));
    }

    @Override
    public void close() {
        for (Disruptor<IngressEvent> disruptor : disruptors) {
            try {
                disruptor.shutdown(SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                disruptor.halt();
            }
        }
    }

}
