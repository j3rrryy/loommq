package dev.j3rrryy.loommq.broker.routing;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import dev.j3rrryy.loommq.broker.retained.RetainedDelivery;
import dev.j3rrryy.loommq.broker.retained.RetainedMessage;
import dev.j3rrryy.loommq.broker.topic.TopicFilterValidator;
import dev.j3rrryy.loommq.broker.topic.TopicMatcher;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.netty.channel.Channel;

public final class SubscriptionRegistry {

    private static final char KEY_SEPARATOR = '\u0000';

    private final ConcurrentHashMap<String, Set<Subscription>> regularSubs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Set<Subscription>> sharedSubs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Channel, Set<Subscription>> byChannel = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicInteger> sharedCursors = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, RetainedMessage> retained = new ConcurrentHashMap<>();

    public SubscriptionRegistry(MeterRegistry registry) {
        Gauge.builder("loommq.messages.retained", retained, ConcurrentHashMap::size).register(registry);
    }

    private static int effectiveQos(int publishQos, int subscriptionQos) {
        return Math.min(publishQos, subscriptionQos);
    }

    private static String shareKey(String group, String filter) {
        return group + KEY_SEPARATOR + filter;
    }

    private static String filterFromKey(String key) {
        return key.substring(key.indexOf(KEY_SEPARATOR) + 1);
    }

    public void subscribe(Channel channel, String filter, int qos, String shareGroup) {
        removeSubscription(channel, filter);
        Subscription sub = new Subscription(channel, filter, qos, shareGroup);
        ConcurrentHashMap<String, Set<Subscription>> index = shareGroup == null ? regularSubs : sharedSubs;
        String key = shareGroup == null ? filter : shareKey(shareGroup, filter);
        index.computeIfAbsent(key, _ -> ConcurrentHashMap.newKeySet()).add(sub);
        byChannel.computeIfAbsent(channel, _ -> ConcurrentHashMap.newKeySet()).add(sub);
    }

    public void unsubscribe(Channel channel, String filter) {
        removeSubscription(channel, filter);
    }

    public void removeChannel(Channel channel) {
        Set<Subscription> subs = byChannel.remove(channel);
        if (subs == null) {
            return;
        }
        for (Subscription sub : subs) {
            ConcurrentHashMap<String, Set<Subscription>> index = sub.shareGroup() == null
                    ? regularSubs
                    : sharedSubs;
            String key = sub.shareGroup() == null ? sub.filter() : shareKey(sub.shareGroup(), sub.filter());
            removeFromIndex(index, key, sub);
        }
    }

    public List<Delivery> findTargets(String topic, int publishQos) {
        List<Delivery> result = new ArrayList<>();

        for (Map.Entry<String, Set<Subscription>> entry : regularSubs.entrySet()) {
            if (TopicMatcher.matches(entry.getKey(), topic)) {
                for (Subscription sub : entry.getValue()) {
                    result.add(new Delivery(sub.channel(), effectiveQos(publishQos, sub.qos())));
                }
            }
        }

        for (Map.Entry<String, Set<Subscription>> entry : sharedSubs.entrySet()) {
            String filter = TopicFilterValidator.actualFilter(filterFromKey(entry.getKey()));
            if (filter == null || !TopicMatcher.matches(filter, topic)) {
                continue;
            }
            List<Subscription> members = List.copyOf(entry.getValue());
            AtomicInteger cursor = sharedCursors.computeIfAbsent(entry.getKey(), _ -> new AtomicInteger());
            Subscription chosen = members.get(Math.floorMod(cursor.getAndIncrement(), members.size()));
            result.add(new Delivery(chosen.channel(), effectiveQos(publishQos, chosen.qos())));
        }

        return result;
    }

    public List<RetainedDelivery> findRetained(String filter) {
        long now = System.currentTimeMillis();
        List<RetainedDelivery> result = new ArrayList<>();
        for (Map.Entry<String, RetainedMessage> entry : retained.entrySet()) {
            RetainedMessage msg = entry.getValue();
            if (msg.expiresAt() > 0 && msg.expiresAt() < now) {
                retained.computeIfPresent(entry.getKey(), (_, v) -> {
                    v.release();
                    return null;
                });
            } else if (TopicMatcher.matches(filter, entry.getKey())) {
                result.add(new RetainedDelivery(entry.getKey(), msg.retain()));
            }
        }
        return result;
    }

    public void storeRetained(String topic, RetainedMessage message) {
        RetainedMessage previous = retained.put(topic, message);
        if (previous != null) {
            previous.release();
        }
    }

    public void clearRetained(String topic) {
        RetainedMessage previous = retained.remove(topic);
        if (previous != null) {
            previous.release();
        }
    }

    public int channelCount() {
        return byChannel.size();
    }

    public int retainedCount() {
        return retained.size();
    }

    private void removeSubscription(Channel channel, String filter) {
        byChannel.computeIfPresent(channel, (_, subs) -> {
            subs.removeIf(s -> s.filter().equals(filter));
            return subs.isEmpty() ? null : subs;
        });
        removeFromIndex(regularSubs, filter, channel);
        String shareGroup = TopicFilterValidator.shareGroup(filter);
        if (shareGroup != null) {
            removeFromIndex(sharedSubs, shareKey(shareGroup, filter), channel);
        }
    }

    private void removeFromIndex(ConcurrentHashMap<String, Set<Subscription>> index, String key,
                                 Subscription sub) {
        index.computeIfPresent(key, (_, set) -> {
            set.remove(sub);
            return set.isEmpty() ? null : set;
        });
    }

    private void removeFromIndex(ConcurrentHashMap<String, Set<Subscription>> index, String key, Channel channel) {
        index.computeIfPresent(key, (_, set) -> {
            set.removeIf(s -> s.channel().equals(channel));
            return set.isEmpty() ? null : set;
        });
    }

}
