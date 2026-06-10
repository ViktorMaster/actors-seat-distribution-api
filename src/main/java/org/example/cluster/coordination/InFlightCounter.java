package org.example.cluster.coordination;

import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.Entity;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityTypeKey;
import org.example.protocol.CborSerializable;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

// Striped, reconcilable in-flight gauge sharded over STRIPE_COUNT entities; producers report their
// full outstanding set (last-writer-wins per producer), totalled by scatter-gather at drain time.
public class InFlightCounter {

    public static final int STRIPE_COUNT = 32;

    // One sharded entity per stripe; entity id is the stripe index as a string.
    public static final EntityTypeKey<Command> ENTITY_KEY =
            EntityTypeKey.create(Command.class, "InFlightStripe");

    public sealed interface Command extends CborSerializable permits Reconcile, QueryPartial {}

    // Producer reports its full outstanding set; accepted iff version ≥ stored (per producer).
    public record Reconcile(String producerId, long version, Set<Long> outstanding) implements Command {}

    // Asks one stripe for its partial in-flight count (summed by totalAggregator).
    public record QueryPartial(ActorRef<Long> replyTo) implements Command {}

    private record StripeEntry(long version, Set<Long> seqNrs) {}

    private InFlightCounter() {}

    // A single stripe: producerId → (version, outstanding seqNrs) for the producers that hash here.
    public static Behavior<Command> create() {
        return Behaviors.setup(ctx -> {
            final Map<String, StripeEntry> data = new HashMap<>();
            return Behaviors.receiveMessage(cmd -> {
                switch (cmd) {
                    case Reconcile r -> {
                        StripeEntry current = data.get(r.producerId());
                        if (current == null || r.version() >= current.version()) {
                            data.put(r.producerId(),
                                    new StripeEntry(r.version(), new HashSet<>(r.outstanding())));
                        }
                    }
                    case QueryPartial q -> {
                        long count = data.values().stream()
                                .mapToLong(e -> e.seqNrs().size())
                                .sum();
                        q.replyTo().tell(count);
                    }
                }
                return Behaviors.same();
            });
        });
    }

    // Registers the stripe sharded region. Call once per node before resolving stripe refs.
    public static void init(ClusterSharding sharding) {
        sharding.init(Entity.of(ENTITY_KEY, entityCtx -> create()));
    }

    // The stripe index that a given producerId always maps to.
    public static int stripeFor(String producerId) {
        return Math.abs(producerId.hashCode()) % STRIPE_COUNT;
    }

    // The stripe entity that owns a producer's in-flight set; a producer only talks to its own stripe.
    public static EntityRef<Command> stripeRefFor(ClusterSharding sharding, String producerId) {
        return sharding.entityRefFor(ENTITY_KEY, String.valueOf(stripeFor(producerId)));
    }

    // Aggregator protocol — internal to a transient scatter-gather actor.
    public interface AggCommand {}

    // One stripe's reply; count == null means the stripe was unavailable (timed out).
    record Partial(Long count) implements AggCommand {}

    // Sums all stripes' partial counts; replies -1 if any stripe is unavailable (an explicit
    // "incomplete" sentinel, never a silent undercount that could trigger a false quiescence).
    public static Behavior<AggCommand> totalAggregator(
            ClusterSharding sharding, Duration timeout, ActorRef<Long> replyTo) {
        return Behaviors.setup(ctx -> {
            // Fixed namespace: query all STRIPE_COUNT stripes ("0".."N-1"); an unwritten stripe replies 0.
            for (int i = 0; i < STRIPE_COUNT; i++) {
                EntityRef<Command> stripe = sharding.entityRefFor(ENTITY_KEY, String.valueOf(i));
                ctx.ask(Long.class, stripe, timeout,
                        QueryPartial::new,
                        (resp, err) -> new Partial(err == null ? resp : null));
            }
            return collecting(replyTo, STRIPE_COUNT, 0, 0L, false);
        });
    }

    // Single-stripe query factory used by tests that inject one counter actor directly.
    public static Function<ActorRef<Long>, Behavior<AggCommand>> singleQuery(ActorRef<Command> counter) {
        return replyTo -> Behaviors.setup(ctx -> {
            ctx.ask(Long.class, counter, Duration.ofSeconds(5),
                    QueryPartial::new,
                    (resp, err) -> new Partial(err == null ? resp : null));
            return collecting(replyTo, 1, 0, 0L, false);
        });
    }

    private static Behavior<AggCommand> collecting(ActorRef<Long> replyTo, int expected,
                                                   int received, long sum, boolean anyFailure) {
        return Behaviors.receive(AggCommand.class)
                .onMessage(Partial.class, p -> {
                    int r = received + 1;
                    long s = sum + (p.count() == null ? 0L : p.count());
                    boolean f = anyFailure || p.count() == null;
                    if (r >= expected) {
                        replyTo.tell(f ? -1L : s);
                        return Behaviors.stopped();
                    }
                    return collecting(replyTo, expected, r, s, f);
                })
                .build();
    }
}