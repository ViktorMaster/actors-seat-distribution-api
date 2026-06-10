package org.example.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;
import org.apache.pekko.http.javadsl.marshallers.jackson.Jackson;
import org.apache.pekko.http.javadsl.model.StatusCodes;
import org.apache.pekko.http.javadsl.server.Route;
import static org.apache.pekko.http.javadsl.server.PathMatchers.segment;
import org.example.cluster.entity.OfferActor;
import org.example.auth.AuthDirectives;
import org.example.persistence.OfferRegistryRepository;
import org.example.persistence.UserRepository;
import org.example.model.OfferListing;
import org.example.model.RatedEntry;
import org.example.api.dto.OfferDetailResponse;
import org.example.api.dto.OfferPageResponse;
import org.example.api.dto.OfferSummaryResponse;
import org.example.api.dto.RatedEntryResponse;
import org.example.protocol.command.OfferCommand;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.stream.Collectors;

public class SharedRoutes extends AuthDirectives {

    // Defaults and bounds for GET /offers pagination.
    private static final int DEFAULT_PAGE_SIZE = 20;
    private static final int MAX_PAGE_SIZE = 100;

    private final ClusterSharding sharding;
    private final Duration askTimeout;
    private final ObjectMapper mapper;
    private final OfferRegistryRepository offerRegistry;
    private final UserRepository userRepository;

    public SharedRoutes(ActorSystem<?> system, Duration askTimeout, ObjectMapper mapper,
                        OfferRegistryRepository offerRegistry, UserRepository userRepository) {
        this.sharding = ClusterSharding.get(system);
        this.askTimeout = askTimeout;
        this.mapper = mapper;
        this.offerRegistry = offerRegistry;
        this.userRepository = userRepository;
    }

    // GET /offers, GET /offers/{id} — public (no authentication).
    public Route routes() {
        return pathPrefix("offers", () ->
            concat(
                pathEnd(() ->
                    get(() -> parameterMap(this::handleListOffers))
                ),
                path(segment(), offerIdStr ->
                    get(() -> withUuid(offerIdStr, this::handleGetOffer))
                )
            )
        );
    }

    private Route handleListOffers(Map<String, String> params) {
        OfferRegistryRepository.OfferFilter filter = new OfferRegistryRepository.OfferFilter(
                params.get("university"), params.get("faculty"),
                params.get("speciality"), params.get("city"));
        int page = Math.max(0, parseInt(params.get("page"), 0));
        int size = clamp(parseInt(params.get("size"), DEFAULT_PAGE_SIZE), 1, MAX_PAGE_SIZE);

        OfferRegistryRepository.OfferPage result = offerRegistry.list(filter, page, size);
        List<OfferSummaryResponse> items = result.items().stream()
                .map(SharedRoutes::toSummary)
                .collect(Collectors.toList());
        return completeOK(
                new OfferPageResponse(items, result.page(), result.size(), result.total()),
                Jackson.marshaller(mapper));
    }

    private Route handleGetOffer(UUID offerId) {
        Optional<OfferListing> offerOpt = offerRegistry.findById(offerId);
        if (offerOpt.isEmpty()) {
            return complete(StatusCodes.NOT_FOUND);
        }
        OfferListing offer = offerOpt.get();
        EntityRef<OfferCommand> ref =
                sharding.entityRefFor(OfferActor.ENTITY_KEY, offerId.toString());
        CompletionStage<List<RatedEntry>> future =
                ref.ask(OfferCommand.GetRatings::new, askTimeout);
        return onSuccess(future, entries -> {
            // entries are already ordered by exam score desc, so the index is the 1-based rank.
            Set<UUID> applicantIds = entries.stream()
                    .map(RatedEntry::applicantId)
                    .collect(Collectors.toSet());
            Map<UUID, String> usernames = userRepository.findUsernames(applicantIds);
            List<RatedEntryResponse> ratings = new java.util.ArrayList<>(entries.size());
            for (int i = 0; i < entries.size(); i++) {
                RatedEntry e = entries.get(i);
                ratings.add(new RatedEntryResponse(
                        i + 1,
                        e.applicantId(),
                        usernames.getOrDefault(e.applicantId(), ""),
                        e.examScore()));
            }
            return completeOK(
                    new OfferDetailResponse(offer.id(), offer.name(), offer.seatLimit(),
                            offer.university(), offer.faculty(), offer.speciality(), offer.city(),
                            ratings),
                    Jackson.marshaller(mapper));
        });
    }

    private static OfferSummaryResponse toSummary(OfferListing o) {
        return new OfferSummaryResponse(o.id(), o.name(), o.seatLimit(),
                o.university(), o.faculty(), o.speciality(), o.city());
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