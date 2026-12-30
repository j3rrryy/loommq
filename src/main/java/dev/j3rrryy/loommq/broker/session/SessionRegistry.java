package dev.j3rrryy.loommq.broker.session;

import java.util.concurrent.ConcurrentHashMap;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

public final class SessionRegistry {

    private final ConcurrentHashMap<String, Session> sessions = new ConcurrentHashMap<>();

    public SessionRegistry(MeterRegistry registry) {
        Gauge.builder("loommq.sessions.active", sessions, ConcurrentHashMap::size).register(registry);
        Gauge.builder("loommq.queue.size", sessions, SessionRegistry::pendingMessages).register(registry);
    }

    private static int pendingMessages(ConcurrentHashMap<String, Session> sessions) {
        int total = 0;
        for (Session session : sessions.values()) {
            total += session.pendingCount();
        }
        return total;
    }

    public Session get(String clientId) {
        return sessions.get(clientId);
    }

    public void put(Session session) {
        sessions.put(session.clientId(), session);
    }

    public void remove(String clientId) {
        Session session = sessions.remove(clientId);
        if (session != null) {
            session.clearPending();
        }
    }

    public void remove(String clientId, Session session) {
        if (sessions.remove(clientId, session)) {
            session.clearPending();
        }
    }

}
