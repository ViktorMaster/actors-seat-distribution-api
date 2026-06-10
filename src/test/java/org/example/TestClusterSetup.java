package org.example;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.apache.pekko.actor.testkit.typed.javadsl.ActorTestKit;
import org.apache.pekko.actor.testkit.typed.javadsl.TestProbe;
import org.apache.pekko.cluster.ClusterEvent;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.Entity;
import org.apache.pekko.cluster.typed.Cluster;
import org.apache.pekko.cluster.typed.Join;
import org.apache.pekko.cluster.typed.Subscribe;
import org.example.cluster.entity.ApplicantActor;
import org.example.cluster.entity.OfferActor;

import java.time.Duration;

// Shared test infra: single-node cluster + in-memory persistence, with cluster-join/sharding helpers.
public final class TestClusterSetup {

    private TestClusterSetup() {}

    // In-memory PersistenceTestKit journal/snapshot + single-node cluster + Jackson serialization bindings.
    public static Config testConfig() {
        // Get in-memory journal + snapshot configs from their Scala companion objects
        Config persistConfig =
                org.apache.pekko.persistence.testkit.PersistenceTestKitPlugin$.MODULE$.config()
                .withFallback(
                org.apache.pekko.persistence.testkit.PersistenceTestKitSnapshotPlugin$.MODULE$.config());

        return persistConfig.withFallback(ConfigFactory.parseString(
                "pekko.actor.provider = cluster\n" +
                "pekko.actor.allow-java-serialization = off\n" +
                "pekko.actor.serialization-bindings {\n" +
                "  \"org.example.protocol.event.ApplicantEvent\" = jackson-json\n" +
                "  \"org.example.protocol.event.OfferEvent\" = jackson-json\n" +
                "  \"org.example.protocol.CborSerializable\" = jackson-cbor\n" +
                "}\n" +
                "pekko.remote.artery.canonical.hostname = 127.0.0.1\n" +
                "pekko.remote.artery.canonical.port = 0\n" +
                "pekko.cluster.min-nr-of-members = 1\n" +
                "app.jwt.secret = test-secret\n" +
                "app.admin.username = admin\n" +
                "app.admin.password = admin-test-pass\n" +
                "app.ask-timeout = 5s\n" +
                "app.cascade.resend-interval = 1s\n"));
    }

    // Joins the node to its own single-node cluster and blocks until it is Up (15s timeout).
    public static void joinCluster(ActorTestKit testKit) {
        Cluster cluster = Cluster.get(testKit.system());
        TestProbe<ClusterEvent.MemberUp> probe = testKit.createTestProbe();
        cluster.subscriptions().tell(
                Subscribe.create(probe.getRef(), ClusterEvent.MemberUp.class));
        cluster.manager().tell(Join.create(cluster.selfMember().address()));
        // (Class, Duration) — note: argument order is Class first, then Duration
        probe.expectMessageClass(ClusterEvent.MemberUp.class, Duration.ofSeconds(15));
    }

    // Registers both entity types with Cluster Sharding on the given system.
    public static void initSharding(ActorTestKit testKit) {
        ClusterSharding sharding = ClusterSharding.get(testKit.system());
        sharding.init(Entity.of(ApplicantActor.ENTITY_KEY,
                ctx -> ApplicantActor.create(ctx.getEntityId())));
        sharding.init(Entity.of(OfferActor.ENTITY_KEY,
                ctx -> OfferActor.create(ctx.getEntityId())));
    }
}