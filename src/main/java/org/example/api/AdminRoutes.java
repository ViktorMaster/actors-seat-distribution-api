package org.example.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.pekko.Done;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;
import org.apache.pekko.http.javadsl.marshallers.jackson.Jackson;
import org.apache.pekko.http.javadsl.model.StatusCodes;
import org.apache.pekko.http.javadsl.server.Route;
import static org.apache.pekko.http.javadsl.server.PathMatchers.segment;
import org.apache.pekko.pattern.StatusReply;
import org.example.cluster.entity.ApplicantActor;
import org.example.cluster.coordination.CampaignCoordinator;
import org.example.cluster.entity.OfferActor;
import org.example.auth.AuthDirectives;
import org.example.auth.AuthService;
import org.example.auth.DuplicateUsernameException;
import org.example.persistence.OfferRegistryRepository;
import org.example.persistence.RatingArchiveRepository;
import org.example.model.Role;
import org.example.api.dto.ArchiveDetailResponse;
import org.example.api.dto.ArchiveListItemResponse;
import org.example.api.dto.ArchiveOfferSummaryResponse;
import org.example.api.dto.ArchiveResponse;
import org.example.api.dto.OfferResponse;
import org.example.api.dto.RegisterApplicantRequest;
import org.example.api.dto.RegisterApplicantResponse;
import org.example.api.dto.RegisterOfferRequest;
import org.example.protocol.command.ApplicantCommand;
import org.example.protocol.command.OfferCommand;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;

public class AdminRoutes extends AuthDirectives {

    // Defaults and bounds for the archive offer-index pagination (mirrors GET /offers).
    private static final int DEFAULT_PAGE_SIZE = 20;
    private static final int MAX_PAGE_SIZE = 100;

    private final ActorSystem<?> system;
    private final ClusterSharding sharding;
    private final String jwtSecret;
    private final Duration askTimeout;
    private final ObjectMapper mapper;
    private final AuthService authService;
    private final OfferRegistryRepository offerRegistry;
    private final AtomicReference<CampaignCoordinator.Phase> phaseRef;
    private final ActorRef<CampaignCoordinator.Command> coordinatorRef;
    private final RatingArchiveRepository archiveRepository;

    public AdminRoutes(ActorSystem<?> system, String jwtSecret, Duration askTimeout, ObjectMapper mapper,
                       AuthService authService,
                       OfferRegistryRepository offerRegistry,
                       AtomicReference<CampaignCoordinator.Phase> phaseRef,
                       ActorRef<CampaignCoordinator.Command> coordinatorRef,
                       RatingArchiveRepository archiveRepository) {
        this.system = system;
        this.sharding = ClusterSharding.get(system);
        this.jwtSecret = jwtSecret;
        this.askTimeout = askTimeout;
        this.mapper = mapper;
        this.authService = authService;
        this.offerRegistry = offerRegistry;
        this.phaseRef = phaseRef;
        this.coordinatorRef = coordinatorRef;
        this.archiveRepository = archiveRepository;
    }

    public Route routes() {
        return pathPrefix("admin", () ->
            authenticated(jwtSecret, jwt ->
                requireRole(jwt, Role.ADMIN, () ->
                    concat(
                        pathPrefix("applicants", () ->
                            pathEnd(() ->
                                post(() ->
                                    entity(Jackson.unmarshaller(mapper, RegisterApplicantRequest.class),
                                            this::handleRegisterApplicant)
                                )
                            )
                        ),
                        pathPrefix("offers", () ->
                            concat(
                                pathEnd(() ->
                                    post(() ->
                                        entity(Jackson.unmarshaller(mapper, RegisterOfferRequest.class),
                                                this::handleRegisterOffer)
                                    )
                                )
                            )
                        ),
                        pathPrefix("archive", () ->
                            concat(
                                pathEnd(() ->
                                    concat(
                                        post(this::handleBeginArchive),
                                        get(this::handleListArchives)
                                    )
                                ),
                                pathPrefix(segment(), archiveIdStr ->
                                    concat(
                                        pathEnd(() ->
                                            get(() -> parameterMap(params ->
                                                withUuid(archiveIdStr, id ->
                                                    handleGetArchive(id, params))))
                                        ),
                                        pathPrefix("offers", () ->
                                            path(segment(), offerIdStr ->
                                                get(() -> withUuid(archiveIdStr, archiveId ->
                                                    withUuid(offerIdStr, offerId ->
                                                        handleGetArchivedOffer(archiveId, offerId))))
                                            )
                                        )
                                    )
                                )
                            )
                        )
                    )
                )
            )
        );
    }

    private Route handleRegisterApplicant(RegisterApplicantRequest req) {
        if (phaseRef.get() != CampaignCoordinator.Phase.ACTIVE) {
            return complete(StatusCodes.LOCKED);
        }
        AuthService.RegisterResult reg;
        try {
            reg = authService.register(req.username(), req.examScore(), Role.APPLICANT);
        } catch (DuplicateUsernameException e) {
            return jsonError(StatusCodes.CONFLICT, e.getMessage());
        }

        EntityRef<ApplicantCommand> ref =
                sharding.entityRefFor(ApplicantActor.ENTITY_KEY, reg.applicantId().toString());
        CompletionStage<StatusReply<Done>> future = ref.ask(
                replyTo -> new ApplicantCommand.Initialize(reg.applicantId(), req.examScore(), replyTo),
                askTimeout);
        return onSuccess(future, reply -> {
            if (reply.isSuccess()) {
                return complete(StatusCodes.CREATED,
                        new RegisterApplicantResponse(reg.applicantId(), reg.activationToken()),
                        Jackson.marshaller(mapper));
            }
            return jsonError(StatusCodes.INTERNAL_SERVER_ERROR, "Actor initialization failed");
        });
    }

    private Route handleRegisterOffer(RegisterOfferRequest req) {
        if (phaseRef.get() != CampaignCoordinator.Phase.ACTIVE) {
            return complete(StatusCodes.LOCKED);
        }
        UUID id = UUID.randomUUID();
        // Descriptive metadata lives only in the registry; the actor gets just name + seatLimit.
        offerRegistry.insert(id, req.name(), req.seatLimit(),
                req.university(), req.faculty(), req.speciality(), req.city());
        EntityRef<OfferCommand> ref =
                sharding.entityRefFor(OfferActor.ENTITY_KEY, id.toString());
        CompletionStage<StatusReply<Done>> future = ref.ask(
                replyTo -> new OfferCommand.Initialize(id, req.name(), req.seatLimit(), replyTo),
                askTimeout);
        return onSuccess(future, reply -> {
            if (reply.isSuccess()) {
                return complete(StatusCodes.CREATED,
                        new OfferResponse(id, req.name(), req.seatLimit(),
                                req.university(), req.faculty(), req.speciality(), req.city()),
                        Jackson.marshaller(mapper));
            }
            return jsonError(StatusCodes.INTERNAL_SERVER_ERROR, "Actor initialization failed");
        });
    }

    private Route handleBeginArchive() {
        if (coordinatorRef == null) {
            return jsonError(StatusCodes.SERVICE_UNAVAILABLE, "Archive coordinator not available");
        }
        CompletionStage<StatusReply<UUID>> future =
                org.apache.pekko.actor.typed.javadsl.AskPattern.ask(
                        coordinatorRef,
                        CampaignCoordinator.BeginArchive::new,
                        askTimeout,
                        system.scheduler());
        return onSuccess(future, reply -> {
            if (reply.isError()) {
                return jsonError(StatusCodes.CONFLICT, reply.getError().getMessage());
            }
            UUID archiveId = reply.getValue();
            return complete(StatusCodes.ACCEPTED,
                    new ArchiveResponse(archiveId),
                    Jackson.marshaller(mapper));
        });
    }

    private Route handleListArchives() {
        if (archiveRepository == null) {
            return completeOK(java.util.List.of(), Jackson.marshaller(mapper));
        }
        var items = archiveRepository.listAll().stream()
                .map(i -> new ArchiveListItemResponse(i.archiveId(), i.status().name(), i.archivedAt()))
                .toList();
        return completeOK(items, Jackson.marshaller(mapper));
    }

    // Archive header + paginated offer index (ids/names only); 404 if unknown, 409 if not COMPLETE.
    private Route handleGetArchive(UUID archiveId, Map<String, String> params) {
        if (archiveRepository == null) {
            return complete(StatusCodes.NOT_FOUND);
        }
        Optional<RatingArchiveRepository.JobSummary> opt = archiveRepository.statusOf(archiveId);
        if (opt.isEmpty()) {
            return complete(StatusCodes.NOT_FOUND);
        }
        RatingArchiveRepository.JobSummary s = opt.get();
        if (s.status() != RatingArchiveRepository.JobStatus.COMPLETE) {
            return jsonError(StatusCodes.CONFLICT,
                    "Archive not available: status=" + s.status().name());
        }

        int page = Math.max(0, parseInt(params.get("page"), 0));
        int size = clamp(parseInt(params.get("size"), DEFAULT_PAGE_SIZE), 1, MAX_PAGE_SIZE);
        RatingArchiveRepository.ArchivedOfferPage result =
                archiveRepository.listArchivedOffers(archiveId, page, size);
        List<ArchiveOfferSummaryResponse> offers = result.items().stream()
                .map(o -> new ArchiveOfferSummaryResponse(o.offerId(), o.name()))
                .toList();
        return completeOK(
                new ArchiveDetailResponse(archiveId, s.completedAt(), s.offerCount(),
                        offers, result.page(), result.size(), result.total()),
                Jackson.marshaller(mapper));
    }

    // One archived offer's snapshot (metadata + ranked ratings); 404 if unknown, 409 if not COMPLETE.
    private Route handleGetArchivedOffer(UUID archiveId, UUID offerId) {
        if (archiveRepository == null) {
            return complete(StatusCodes.NOT_FOUND);
        }
        Optional<RatingArchiveRepository.JobSummary> opt = archiveRepository.statusOf(archiveId);
        if (opt.isEmpty()) {
            return complete(StatusCodes.NOT_FOUND);
        }
        if (opt.get().status() != RatingArchiveRepository.JobStatus.COMPLETE) {
            return jsonError(StatusCodes.CONFLICT,
                    "Archive not available: status=" + opt.get().status().name());
        }
        Optional<String> json = archiveRepository.fetchArchivedOffer(archiveId, offerId);
        if (json.isEmpty()) {
            return complete(StatusCodes.NOT_FOUND);
        }
        try {
            // Stored row is already the enriched offer snapshot; emit it verbatim as JSON.
            return completeOK(mapper.readTree(json.get()), Jackson.marshaller(mapper));
        } catch (Exception e) {
            return jsonError(StatusCodes.INTERNAL_SERVER_ERROR, "Corrupt archive entry");
        }
    }

    private static int parseInt(String value, int fallback) {
        if (value == null || value.isBlank()) return fallback;
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private static int clamp(int value, int min, int max) {
        return Math.max(min, Math.min(max, value));
    }
}