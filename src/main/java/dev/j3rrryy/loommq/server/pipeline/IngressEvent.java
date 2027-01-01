package dev.j3rrryy.loommq.server.pipeline;

import io.netty.channel.Channel;
import lombok.Getter;
import lombok.experimental.Accessors;

@Getter
@Accessors(fluent = true)
public final class IngressEvent {

    private Kind kind;
    private Channel channel;
    private String clientId;
    private String topic;
    private byte[] payload;
    private int qos;
    private int packetId;
    private boolean retain;
    private long expiryTime;
    private byte reasonCode;

    @SuppressWarnings("checkstyle:ParameterNumber")
    public void set(Kind kind, Channel channel, String clientId, String topic, byte[] payload,
                    int qos, int packetId, boolean retain, long expiryTime, byte reasonCode) {
        this.kind = kind;
        this.channel = channel;
        this.clientId = clientId;
        this.topic = topic;
        this.payload = payload;
        this.qos = qos;
        this.packetId = packetId;
        this.retain = retain;
        this.expiryTime = expiryTime;
        this.reasonCode = reasonCode;
    }

    public void clear() {
        kind = null;
        channel = null;
        clientId = null;
        topic = null;
        payload = null;
        qos = 0;
        packetId = 0;
        retain = false;
        expiryTime = 0;
        reasonCode = 0;
    }

    public enum Kind {
        PUBLISH,
        WILL,
        PUBACK,
        PUBREC,
        PUBREL,
        PUBCOMP,
        CLEAN_INCOMING
    }

}
