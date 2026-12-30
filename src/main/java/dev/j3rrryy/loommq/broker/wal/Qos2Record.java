package dev.j3rrryy.loommq.broker.wal;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public record Qos2Record(String clientId, int packetId, Phase phase, OutboundMessage message) {

    private static final int MAGIC = -1;
    private static final int MIN_RECORD_SIZE = 13;
    private static final int OUTBOUND_HEADER_SIZE = 1 + Integer.BYTES;

    public Qos2Record(String clientId, int packetId, Phase phase) {
        this(clientId, packetId, phase, null);
    }

    public static Qos2Record fromBytes(byte[] bytes) {
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        if (buffer.remaining() < MIN_RECORD_SIZE || buffer.getInt() != MAGIC) {
            return null;
        }
        Phase phase = Phase.fromCode(buffer.get());
        if (phase == null) {
            return null;
        }
        int clientIdLength = buffer.getInt();
        if (clientIdLength < 0 || clientIdLength > buffer.remaining() - Integer.BYTES) {
            return null;
        }
        byte[] clientIdBytes = new byte[clientIdLength];
        buffer.get(clientIdBytes);
        int packetId = buffer.getInt();
        if (packetId < 0 || packetId > 65535) {
            return null;
        }
        OutboundMessage message = readMessage(buffer);
        return new Qos2Record(new String(clientIdBytes, StandardCharsets.UTF_8), packetId, phase, message);
    }

    private static OutboundMessage readMessage(ByteBuffer buffer) {
        if (buffer.remaining() < OUTBOUND_HEADER_SIZE) {
            return null;
        }
        boolean retain = (buffer.get() & 0x01) != 0;
        int topicLength = buffer.getInt();
        if (topicLength < 0 || topicLength > buffer.remaining()) {
            return null;
        }
        byte[] topicBytes = new byte[topicLength];
        buffer.get(topicBytes);
        byte[] payload = new byte[buffer.remaining()];
        buffer.get(payload);
        return new OutboundMessage(new String(topicBytes, StandardCharsets.UTF_8), payload, retain);
    }

    public byte[] toBytes() {
        byte[] clientIdBytes = clientId.getBytes(StandardCharsets.UTF_8);
        byte[] topicBytes = message == null ? null : message.topic().getBytes(StandardCharsets.UTF_8);
        int size = Integer.BYTES + 1 + Integer.BYTES + clientIdBytes.length + Integer.BYTES;
        if (message != null) {
            size += OUTBOUND_HEADER_SIZE + topicBytes.length + message.payload().length;
        }
        ByteBuffer buffer = ByteBuffer.allocate(size);
        buffer.putInt(MAGIC);
        buffer.put((byte) phase.code());
        buffer.putInt(clientIdBytes.length);
        buffer.put(clientIdBytes);
        buffer.putInt(packetId);
        if (message != null) {
            buffer.put((byte) (message.retain() ? 1 : 0));
            buffer.putInt(topicBytes.length);
            buffer.put(topicBytes);
            buffer.put(message.payload());
        }
        return buffer.array();
    }

    public enum Phase {
        INBOUND_RECEIVED(1),
        INBOUND_COMPLETED(2),
        OUTBOUND_AWAITING_PUBREC(3),
        OUTBOUND_AWAITING_PUBCOMP(4),
        OUTBOUND_COMPLETED(5),
        CLEAR(6);

        private final int code;

        Phase(int code) {
            this.code = code;
        }

        public static Phase fromCode(int code) {
            return switch (code) {
                case 1 -> INBOUND_RECEIVED;
                case 2 -> INBOUND_COMPLETED;
                case 3 -> OUTBOUND_AWAITING_PUBREC;
                case 4 -> OUTBOUND_AWAITING_PUBCOMP;
                case 5 -> OUTBOUND_COMPLETED;
                case 6 -> CLEAR;
                default -> null;
            };
        }

        public int code() {
            return code;
        }
    }

    @SuppressWarnings("ArrayRecordComponent")
    public record OutboundMessage(String topic, byte[] payload, boolean retain) {

    }

}
