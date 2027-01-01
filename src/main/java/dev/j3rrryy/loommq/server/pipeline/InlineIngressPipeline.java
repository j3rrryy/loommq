package dev.j3rrryy.loommq.server.pipeline;

import io.netty.channel.Channel;
import lombok.RequiredArgsConstructor;

@RequiredArgsConstructor
public final class InlineIngressPipeline implements IngressPipeline {

    private final IngressProcessor processor;

    @Override
    @SuppressWarnings("checkstyle:ParameterNumber")
    public boolean submit(IngressEvent.Kind kind, Channel channel, String clientId, String topic, byte[] payload,
                          int qos, int packetId, boolean retain, long expiryTime, byte reasonCode) {
        IngressEvent event = new IngressEvent();
        event.set(kind, channel, clientId, topic, payload, qos, packetId, retain, expiryTime, reasonCode);
        processor.process(event);
        return true;
    }

    @Override
    public void close() {
    }

}
