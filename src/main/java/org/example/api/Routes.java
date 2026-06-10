package org.example.api;

import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.fasterxml.jackson.module.paramnames.ParameterNamesModule;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.http.javadsl.server.AllDirectives;
import org.apache.pekko.http.javadsl.server.Route;
import com.typesafe.config.Config;
import org.example.cluster.coordination.CampaignCoordinator;
import org.example.auth.AuthService;
import org.example.persistence.OfferRegistryRepository;
import org.example.persistence.RatingArchiveRepository;
import org.example.persistence.UserRepository;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

public class Routes extends AllDirectives {

    private final Route route;

    // Production constructor — phase check is live.
    public Routes(ActorSystem<?> system, AuthService authService, UserRepository userRepository,
                  OfferRegistryRepository offerRegistry,
                  AtomicReference<CampaignCoordinator.Phase> phaseRef,
                  ActorRef<CampaignCoordinator.Command> coordinatorRef,
                  RatingArchiveRepository archiveRepository) {
        Config config = system.settings().config();
        String jwtSecret = config.getString("app.jwt.secret");
        Duration askTimeout = config.getDuration("app.ask-timeout");

        ObjectMapper mapper = JsonMapper.builder()
                .addModule(new ParameterNamesModule())
                .addModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .build();

        PublicRoutes publicRoutes = new PublicRoutes(authService, jwtSecret, mapper);
        AdminRoutes adminRoutes = new AdminRoutes(system, jwtSecret, askTimeout, mapper,
                authService, offerRegistry, phaseRef, coordinatorRef, archiveRepository);
        ApplicantRoutes applicantRoutes = new ApplicantRoutes(system, jwtSecret, askTimeout, mapper,
                userRepository, offerRegistry, phaseRef);
        SharedRoutes sharedRoutes = new SharedRoutes(system, askTimeout, mapper, offerRegistry, userRepository);

        this.route = concat(
                publicRoutes.routes(),
                adminRoutes.routes(),
                applicantRoutes.routes(),
                sharedRoutes.routes()
        );
    }

    // Test constructor — phase check always passes (phase is permanently ACTIVE).
    public Routes(ActorSystem<?> system, AuthService authService, UserRepository userRepository,
                  OfferRegistryRepository offerRegistry) {
        this(system, authService, userRepository, offerRegistry,
                new AtomicReference<>(CampaignCoordinator.Phase.ACTIVE), null, null);
    }

    public Route route() {
        return route;
    }
}