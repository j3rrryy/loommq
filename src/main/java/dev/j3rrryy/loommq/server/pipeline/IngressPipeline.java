package dev.j3rrryy.loommq.server.pipeline;

import io.netty.channel.Channel;

public interface IngressPipeline extends AutoCloseable {

    @SuppressWarnings("checkstyle:ParameterNumber")
    boolean submit(IngressEvent.Kind kind, Channel channel, String clientId, String topic, byte[] payload,
                   int qos, int packetId, boolean retain, long expiryTime, byte reasonCode);

    @Override
    void close();

}
