package org.example.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.pekko.Done;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;
import org.apache.pekko.http.javadsl.marshallers.jackson.Jackson;
import org.apache.pekko.http.javadsl.model.StatusCodes;
import org.apache.pekko.http.javadsl.server.Route;
import org.apache.pekko.pattern.StatusReply;
import org.example.cluster.entity.ApplicantActor;
import org.example.cluster.coordination.CampaignCoordinator;
import org.example.auth.AuthDirectives;
import org.example.auth.JwtUtil;
import org.example.persistence.OfferRegistryRepository;
import org.example.persistence.UserRepository;
import org.example.model.OfferListing;
import org.example.model.PriorityEntry;
import org.example.model.Role;
import org.example.model.User;
import org.example.api.dto.AddPriorityRequest;
import org.example.api.dto.MeResponse;
import org.example.api.dto.PriorityStatus;
import org.example.protocol.command.ApplicantCommand;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

public class ApplicantRoutes extends AuthDirectives {

    private final ClusterSharding sharding;
    private final String jwtSecret;
    private final Duration askTimeout;
    private final ObjectMapper mapper;
    private final UserRepository userRepository;
    private final OfferRegistryRepository offerRegistry;
    private final AtomicReference<CampaignCoordinator.Phase> phaseRef;

    public ApplicantRoutes(ActorSystem<?> system, String jwtSecret, Duration askTimeout, ObjectMapper mapper,
                           UserRepository userRepository, OfferRegistryRepository offerRegistry,
                           AtomicReference<CampaignCoordinator.Phase> phaseRef) {
        this.sharding = ClusterSharding.get(system);
        this.jwtSecret = jwtSecret;
        this.askTimeout = askTimeout;
        this.mapper = mapper;
        this.userRepository = userRepository;
        this.offerRegistry = offerRegistry;
        this.phaseRef = phaseRef;
    }

    public Route routes() {
        return pathPrefix("me", () ->
            authenticated(jwtSecret, jwt ->
                requireRole(jwt, Role.APPLICANT, () -> {
                    UUID callerId = JwtUtil.extractUserId(jwt);
                    EntityRef<ApplicantCommand> ref =
                            sharding.entityRefFor(ApplicantActor.ENTITY_KEY, callerId.toString());
                    return concat(
                        pathEnd(() ->
                            get(() -> handleGetMe(callerId, ref))
                        ),
                        pathPrefix("priorities", () ->
                            pathEnd(() ->
                                post(() ->
                                    entity(Jackson.unmarshaller(mapper, AddPriorityRequest.class),
                                            req -> handleAddPriority(ref, req))
                                )
                            )
                        )
                    );
                })
            )
        );
    }

    private Route handleGetMe(UUID callerId, EntityRef<ApplicantCommand> ref) {
        CompletionStage<StatusReply<ApplicantCommand.Status>> future =
                ref.ask(ApplicantCommand.GetStatus::new, askTimeout);
        return onSuccess(future, reply -> {
            if (reply.isError()) {
                return complete(StatusCodes.NOT_FOUND);
            }
            ApplicantCommand.Status status = reply.getValue();
            String username = userRepository.findByApplicantId(callerId)
                    .map(User::username).orElse("");
            boolean unplaced = status.currentOfferId() == null;
            Set<UUID> offerIds = status.priorities().stream()
                    .map(PriorityEntry::offerId)
                    .collect(Collectors.toSet());
            Map<UUID, OfferListing> offers = offerRegistry.findByIds(offerIds);
            List<PriorityStatus> priorities = status.priorities().stream()
                    .map(p -> {
                        OfferListing offer = offers.get(p.offerId());
                        return new PriorityStatus(
                                p.offerId(),
                                offer != null ? offer.name() : "",
                                offer != null ? offer.seatLimit() : 0,
                                p.priorityIndex(),
                                p.offerId().equals(status.currentOfferId()));
                    })
                    .collect(Collectors.toList());
            return completeOK(
                    new MeResponse(username, status.examScore(), status.currentOfferId(),
                            unplaced, priorities),
                    Jackson.marshaller(mapper));
        });
    }

    private Route handleAddPriority(EntityRef<ApplicantCommand> ref, AddPriorityRequest req) {
        if (phaseRef.get() != CampaignCoordinator.Phase.ACTIVE) {
            return complete(StatusCodes.LOCKED);
        }
        if (offerRegistry.findById(req.offerId()).isEmpty()) {
            return jsonError(StatusCodes.UNPROCESSABLE_CONTENT,
                    "Offer not found: " + req.offerId());
        }
        PriorityEntry entry = new PriorityEntry(req.offerId(), req.priorityIndex());
        CompletionStage<StatusReply<Done>> future = ref.ask(
                replyTo -> new ApplicantCommand.AddPriorityEntry(entry, replyTo),
                askTimeout);
        return onSuccess(future, reply -> {
            if (reply.isSuccess()) {
                return complete(StatusCodes.OK);
            }
            return jsonError(StatusCodes.UNPROCESSABLE_CONTENT,
                    reply.getError().getMessage());
        });
    }

}