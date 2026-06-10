package org.example;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.fasterxml.jackson.module.paramnames.ParameterNamesModule;
import org.apache.pekko.actor.CoordinatedShutdown;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.cluster.ddata.LWWRegister;
import org.apache.pekko.cluster.ddata.typed.javadsl.DistributedData;
import org.apache.pekko.cluster.ddata.typed.javadsl.Replicator;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.Entity;
import org.apache.pekko.cluster.typed.ClusterSingleton;
import org.apache.pekko.cluster.typed.SingletonActor;
import org.apache.pekko.http.javadsl.Http;
import com.typesafe.config.Config;
import org.example.auth.AuthService;
import org.example.persistence.Database;
import org.example.persistence.OfferRegistryRepository;
import org.example.persistence.RatingArchiveRepository;
import org.example.persistence.UserRepository;
import org.example.api.Routes;
import org.example.cluster.entity.ApplicantActor;
import org.example.cluster.entity.OfferActor;
import org.example.cluster.coordination.InFlightCounter;
import org.example.cluster.coordination.CampaignCoordinator;
import org.example.cluster.coordination.ArchiveCoordinator;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

public class Bootstrap {

    public static Behavior<Void> create() {
        return Behaviors.setup(ctx -> {
            var system = ctx.getSystem();
            Config config = system.settings().config();

            DataSource ds = Database.create(config);
            UserRepository userRepository = new UserRepository(ds);
            OfferRegistryRepository offerRegistry = new OfferRegistryRepository(ds);
            RatingArchiveRepository archiveRepository = new RatingArchiveRepository(ds);
            AuthService authService = new AuthService(userRepository);

            ObjectMapper mapper = JsonMapper.builder()
                    .addModule(new ParameterNamesModule())
                    .addModule(new JavaTimeModule())
                    .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                    .build();

            String adminUsername = config.getString("app.admin.username");
            String adminPassword = config.getString("app.admin.password");
            authService.seedAdmin(adminUsername, adminPassword);
            system.log().info("Admin seeding complete (username={})", adminUsername);

            ClusterSharding sharding = ClusterSharding.get(system);

            // In-flight counter: sharded, rebuildable cache; each entity reports to the stripe its id hashes to.
            InFlightCounter.init(sharding);

            sharding.init(Entity.of(ApplicantActor.ENTITY_KEY,
                    entityCtx -> ApplicantActor.create(entityCtx.getEntityId(),
                            InFlightCounter.stripeRefFor(sharding, entityCtx.getEntityId()))));
            sharding.init(Entity.of(OfferActor.ENTITY_KEY,
                    entityCtx -> OfferActor.create(entityCtx.getEntityId(),
                            InFlightCounter.stripeRefFor(sharding, entityCtx.getEntityId()))));

            // Campaign phase reference — read locally by route handlers.
            AtomicReference<CampaignCoordinator.Phase> phaseRef =
                    new AtomicReference<>(CampaignCoordinator.Phase.ACTIVE);

            // Subscribe to DistributedData so the phaseRef stays current on every node.
            Behavior<Replicator.SubscribeResponse<LWWRegister<String>>> phaseSubBehavior = Behaviors.setup(sCtx -> {
                DistributedData.get(sCtx.getSystem()).replicator().tell(
                        new Replicator.Subscribe<>(CampaignCoordinator.PHASE_KEY, sCtx.getSelf()));
                return Behaviors.receiveMessage(msg -> {
                    if (msg instanceof Replicator.Changed<LWWRegister<String>> changed) {
                        String raw = changed.get(CampaignCoordinator.PHASE_KEY).getValue();
                        try { phaseRef.set(CampaignCoordinator.Phase.valueOf(raw)); }
                        catch (IllegalArgumentException ignored) {}
                    }
                    return Behaviors.same();
                });
            });
            ctx.spawn(phaseSubBehavior, "phase-subscriber");

            // Campaign coordinator cluster singleton.
            Duration resendInterval = config.getDuration("app.cascade.resend-interval");
            Duration drainTimeout  = config.getDuration("app.quiescence.drain-timeout");
            Duration askTimeout    = config.getDuration("app.ask-timeout");

            // Archive worker factory; the coordinator ref is injected via a holder after singleton.init().
            @SuppressWarnings("unchecked")
            ActorRef<CampaignCoordinator.Command>[] coordinatorHolder = new ActorRef[1];
            java.util.function.Function<UUID, Behavior<ArchiveCoordinator.Command>> archiveFactory =
                    archiveId -> ArchiveCoordinator.create(
                            archiveId,
                            offerRegistry.listAll(),
                            sharding,
                            archiveRepository,
                            userRepository,
                            mapper,
                            coordinatorHolder[0],
                            askTimeout);

            // Drain-time in-flight query: scatter-gather over all stripes (rare, off the hot path).
            java.util.function.Function<ActorRef<Long>, Behavior<InFlightCounter.AggCommand>> totalQuery =
                    replyTo -> InFlightCounter.totalAggregator(sharding, askTimeout, replyTo);

            ClusterSingleton singleton = ClusterSingleton.get(system);
            ActorRef<CampaignCoordinator.Command> coordinatorRef = singleton.init(SingletonActor.of(
                    CampaignCoordinator.create(totalQuery, phaseRef, resendInterval, drainTimeout, archiveFactory),
                    "CampaignCoordinator"));
            coordinatorHolder[0] = coordinatorRef;

            String host = config.getString("app.http.host");
            int port = config.getInt("app.http.port");

            Routes routes = new Routes(system, authService, userRepository, offerRegistry,
                    phaseRef, coordinatorRef, archiveRepository);

            Http.get(system)
                    .newServerAt(host, port)
                    .bind(routes.route())
                    .whenComplete((binding, throwable) -> {
                        if (throwable != null) {
                            system.log().error("Failed to bind HTTP server: {}", throwable.getMessage());
                            system.terminate();
                        } else {
                            system.log().info("HTTP server listening on {}:{}", host, port);
                            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                                try {
                                    binding.terminate(Duration.ofSeconds(10))
                                            .toCompletableFuture().join();
                                } catch (Exception ignored) {}
                                CoordinatedShutdown.get(system)
                                        .run(CoordinatedShutdown.clusterLeavingReason());
                                system.getWhenTerminated().toCompletableFuture().join();
                            }));
                        }
                    });

            return Behaviors.empty();
        });
    }
}