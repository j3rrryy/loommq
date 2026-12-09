package dev.j3rrryy.loommq.wal;

import java.util.function.Consumer;

public interface Wal extends AutoCloseable {

    void append(byte[] payload);

    byte[] read(long offset);

    long nextOffset();

    void replay(Consumer<byte[]> consumer);

    @Override
    void close();

}
