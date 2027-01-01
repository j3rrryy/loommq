package dev.j3rrryy.loommq.broker.routing;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import dev.j3rrryy.loommq.broker.retained.RetainedDelivery;
import dev.j3rrryy.loommq.broker.retained.RetainedMessage;
import dev.j3rrryy.loommq.broker.topic.TopicFilterValidator;
import dev.j3rrryy.loommq.broker.topic.TopicMatcher;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.netty.channel.Channel;

public final class SubscriptionRegistry {

    private final TrieNode root = new TrieNode();
    private final SharedNode sharedRoot = new SharedNode();
    private final ConcurrentHashMap<Channel, Set<Subscription>> byChannel = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, RetainedMessage> retained = new ConcurrentHashMap<>();

    public SubscriptionRegistry(MeterRegistry registry) {
        Gauge.builder("loommq.messages.retained", retained, ConcurrentHashMap::size).register(registry);
    }

    private static int effectiveQos(int publishQos, int subscriptionQos) {
        return Math.min(publishQos, subscriptionQos);
    }

    private static TrieNode plusChild(TrieNode node) {
        TrieNode next = node.plusChild.get();
        if (next == null) {
            TrieNode created = new TrieNode();
            next = node.plusChild.compareAndSet(null, created) ? created : node.plusChild.get();
        }
        return next;
    }

    private static SharedNode plusSharedChild(SharedNode node) {
        SharedNode next = node.plusChild.get();
        if (next == null) {
            SharedNode created = new SharedNode();
            next = node.plusChild.compareAndSet(null, created) ? created : node.plusChild.get();
        }
        return next;
    }

    public void subscribe(Channel channel, String filter, int qos, String shareGroup) {
        removeSubscription(channel, filter);
        Subscription sub = new Subscription(channel, filter, qos, shareGroup);
        if (shareGroup == null) {
            addRegular(sub);
        } else {
            addShared(sub);
        }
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
            if (sub.shareGroup() == null) {
                removeRegular(channel, sub.filter());
            } else {
                removeShared(channel, sub.shareGroup(), sub.filter());
            }
        }
    }

    public List<Delivery> findTargets(String topic, int publishQos) {
        List<Delivery> result = new ArrayList<>();
        String[] segments = topic.split("/", -1);
        collectRegularNode(root, segments, 0, publishQos, result);
        collectSharedNode(sharedRoot, segments, 0, publishQos, result);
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
        String shareGroup = TopicFilterValidator.shareGroup(filter);
        if (shareGroup == null) {
            removeRegular(channel, filter);
        } else {
            removeShared(channel, shareGroup, filter);
        }
    }

    private void addRegular(Subscription sub) {
        String[] parts = sub.filter().split("/", -1);
        TrieNode node = root;
        for (String part : parts) {
            if (part.equals("#")) {
                node.hashSubs.add(sub);
                return;
            }
            if (part.equals("+")) {
                node = plusChild(node);
            } else {
                node = node.children.computeIfAbsent(part, _ -> new TrieNode());
            }
        }
        node.exactSubs.add(sub);
    }

    private void removeRegular(Channel channel, String filter) {
        String[] parts = filter.split("/", -1);
        TrieNode node = root;
        for (String part : parts) {
            if (part.equals("#")) {
                node.hashSubs.removeIf(s -> s.channel().equals(channel));
                return;
            }
            if (part.equals("+")) {
                node = node.plusChild.get();
            } else {
                node = node.children.get(part);
            }
            if (node == null) {
                return;
            }
        }
        node.exactSubs.removeIf(s -> s.channel().equals(channel));
    }

    private void addShared(Subscription sub) {
        String actual = TopicFilterValidator.actualFilter(sub.filter());
        if (actual == null) {
            return;
        }
        String[] parts = actual.split("/", -1);
        SharedNode node = sharedRoot;
        for (String part : parts) {
            if (part.equals("#")) {
                node.hashGroups.compute(sub.shareGroup(), (_, existing) -> {
                    SharedGroup group = existing != null ? existing : new SharedGroup();
                    group.members.add(sub);
                    return group;
                });
                return;
            }
            if (part.equals("+")) {
                node = plusSharedChild(node);
            } else {
                node = node.children.computeIfAbsent(part, _ -> new SharedNode());
            }
        }
        node.exactGroups.compute(sub.shareGroup(), (_, existing) -> {
            SharedGroup group = existing != null ? existing : new SharedGroup();
            group.members.add(sub);
            return group;
        });
    }

    private void removeShared(Channel channel, String shareGroup, String filter) {
        String actual = TopicFilterValidator.actualFilter(filter);
        if (actual == null) {
            return;
        }
        String[] parts = actual.split("/", -1);
        SharedNode node = sharedRoot;
        for (String part : parts) {
            if (part.equals("#")) {
                removeSharedGroup(node.hashGroups, shareGroup, channel);
                return;
            }
            if (part.equals("+")) {
                node = node.plusChild.get();
            } else {
                node = node.children.get(part);
            }
            if (node == null) {
                return;
            }
        }
        removeSharedGroup(node.exactGroups, shareGroup, channel);
    }

    private void removeSharedGroup(ConcurrentHashMap<String, SharedGroup> groups, String shareGroup, Channel channel) {
        groups.computeIfPresent(shareGroup, (_, group) -> {
            group.members.removeIf(s -> s.channel().equals(channel));
            return group.members.isEmpty() ? null : group;
        });
    }

    private void collectRegularNode(TrieNode node, String[] segments, int index, int publishQos,
                                    List<Delivery> result) {
        if (!node.hashSubs.isEmpty()) {
            for (Subscription sub : node.hashSubs) {
                result.add(new Delivery(sub.channel(), effectiveQos(publishQos, sub.qos())));
            }
        }
        if (index == segments.length) {
            if (!node.exactSubs.isEmpty()) {
                for (Subscription sub : node.exactSubs) {
                    result.add(new Delivery(sub.channel(), effectiveQos(publishQos, sub.qos())));
                }
            }
            return;
        }
        String segment = segments[index];
        TrieNode exact = node.children.get(segment);
        if (exact != null) {
            collectRegularNode(exact, segments, index + 1, publishQos, result);
        }
        TrieNode plus = node.plusChild.get();
        if (plus != null) {
            collectRegularNode(plus, segments, index + 1, publishQos, result);
        }
    }

    private void collectSharedNode(SharedNode node, String[] segments, int index, int publishQos,
                                   List<Delivery> result) {
        if (!node.hashGroups.isEmpty()) {
            for (SharedGroup group : node.hashGroups.values()) {
                pickShared(group, publishQos, result);
            }
        }
        if (index == segments.length) {
            if (!node.exactGroups.isEmpty()) {
                for (SharedGroup group : node.exactGroups.values()) {
                    pickShared(group, publishQos, result);
                }
            }
            return;
        }
        String segment = segments[index];
        SharedNode exact = node.children.get(segment);
        if (exact != null) {
            collectSharedNode(exact, segments, index + 1, publishQos, result);
        }
        SharedNode plus = node.plusChild.get();
        if (plus != null) {
            collectSharedNode(plus, segments, index + 1, publishQos, result);
        }
    }

    private void pickShared(SharedGroup group, int publishQos, List<Delivery> result) {
        List<Subscription> members = List.copyOf(group.members);
        if (members.isEmpty()) {
            return;
        }
        Subscription chosen = members.get(Math.floorMod(group.cursor.getAndIncrement(), members.size()));
        result.add(new Delivery(chosen.channel(), effectiveQos(publishQos, chosen.qos())));
    }

    private static final class TrieNode {

        final ConcurrentHashMap<String, TrieNode> children = new ConcurrentHashMap<>();
        final Set<Subscription> exactSubs = ConcurrentHashMap.newKeySet();
        final Set<Subscription> hashSubs = ConcurrentHashMap.newKeySet();
        final AtomicReference<TrieNode> plusChild = new AtomicReference<>();

    }

    private static final class SharedNode {

        final ConcurrentHashMap<String, SharedNode> children = new ConcurrentHashMap<>();
        final ConcurrentHashMap<String, SharedGroup> exactGroups = new ConcurrentHashMap<>();
        final ConcurrentHashMap<String, SharedGroup> hashGroups = new ConcurrentHashMap<>();
        final AtomicReference<SharedNode> plusChild = new AtomicReference<>();

    }

    private static final class SharedGroup {

        final Set<Subscription> members = ConcurrentHashMap.newKeySet();
        final AtomicInteger cursor = new AtomicInteger();

    }

}
