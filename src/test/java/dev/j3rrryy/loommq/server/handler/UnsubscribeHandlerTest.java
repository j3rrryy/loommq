package dev.j3rrryy.loommq.server.handler;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import dev.j3rrryy.loommq.auth.AuthenticationHandler;
import dev.j3rrryy.loommq.auth.Permission;
import dev.j3rrryy.loommq.auth.User;
import dev.j3rrryy.loommq.broker.routing.SubscriptionRegistry;
import dev.j3rrryy.loommq.broker.session.Session;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttReasonCodes;
import io.netty.handler.codec.mqtt.MqttUnsubAckMessage;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class UnsubscribeHandlerTest {

    private SimpleMeterRegistry registry;
    private SubscriptionRegistry subscriptions;
    private Session session;
    private EmbeddedChannel channel;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        subscriptions = new SubscriptionRegistry(registry);
        session = new Session("subscriber", 0, 10, registry);
        channel = new EmbeddedChannel(new UnsubscribeHandler(subscriptions));
        channel.attr(AuthenticationHandler.USER_KEY).set(new User("user", "hash",
                List.of(new Permission(Permission.Action.ALL, "#"))));
        channel.attr(AuthenticationHandler.SESSION_KEY).set(session);
        subscriptions.subscribe(channel, "test/#", 1, null);
        session.addSubscription("test/#", 1);
    }

    @AfterEach
    void tearDown() {
        channel.finishAndReleaseAll();
        registry.close();
    }

    @Test
    void removesSubscriptionAndAcknowledges() {
        channel.writeInbound(MqttMessageBuilders.unsubscribe()
                .messageId(1)
                .addTopicFilter("test/#")
                .build());

        MqttUnsubAckMessage unsubAck = channel.readOutbound();
        assertThat(unsubAck.payload().unsubscribeReasonCodes())
                .containsExactly((short) MqttReasonCodes.UnsubAck.SUCCESS.byteValue());
        assertThat(session.subscriptions()).isEmpty();
        assertThat(subscriptions.findTargets("test/a", 0)).isEmpty();
        ReferenceCountUtil.release(unsubAck);
    }

    @Test
    void acknowledgesUnknownFilter() {
        channel.writeInbound(MqttMessageBuilders.unsubscribe()
                .messageId(2)
                .addTopicFilter("unknown/#")
                .build());

        MqttUnsubAckMessage unsubAck = channel.readOutbound();
        assertThat(unsubAck.payload().unsubscribeReasonCodes())
                .containsExactly((short) MqttReasonCodes.UnsubAck.SUCCESS.byteValue());
        assertThat(subscriptions.findTargets("test/a", 0)).hasSize(1);
        ReferenceCountUtil.release(unsubAck);
    }

}
