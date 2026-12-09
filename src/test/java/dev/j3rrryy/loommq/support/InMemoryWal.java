package dev.j3rrryy.loommq.support;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import dev.j3rrryy.loommq.wal.Wal;

public final class InMemoryWal implements Wal {

    private final List<byte[]> records = new ArrayList<>();

    @Override
    public void append(byte[] payload) {
        records.add(payload.clone());
    }

    @Override
    public byte[] read(long offset) {
        if (offset < 0 || offset >= records.size()) {
            return null;
        }
        return records.get((int) offset).clone();
    }

    @Override
    public long nextOffset() {
        return records.size();
    }

    @Override
    public void replay(Consumer<byte[]> consumer) {
        records.forEach(record -> consumer.accept(record.clone()));
    }

    @Override
    public void close() {
    }

    public List<byte[]> records() {
        return records;
    }

}
