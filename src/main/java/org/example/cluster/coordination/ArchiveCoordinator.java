package org.example.cluster.coordination;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.Behavior;
import org.apache.pekko.actor.typed.javadsl.AbstractBehavior;
import org.apache.pekko.actor.typed.javadsl.ActorContext;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.actor.typed.javadsl.Receive;
import org.apache.pekko.cluster.sharding.typed.javadsl.ClusterSharding;
import org.apache.pekko.cluster.sharding.typed.javadsl.EntityRef;
import org.example.persistence.RatingArchiveRepository;
import org.example.persistence.UserRepository;
import org.example.cluster.entity.OfferActor;
import org.example.model.OfferListing;
import org.example.model.RatedEntry;
import org.example.protocol.command.OfferCommand;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

// Transient worker: snapshots each offer's rated list to a rating_archives row, then signals ArchiveComplete.
public class ArchiveCoordinator extends AbstractBehavior<ArchiveCoordinator.Command> {

    public sealed interface Command {}

    record RatingsResult(UUID offerId, List<RatedEntry> ratings) implements Command {}
    record RatingsError(UUID offerId, Throwable cause) implements Command {}

    public static Behavior<Command> create(
            UUID archiveId,
            List<OfferListing> offers,
            ClusterSharding sharding,
            RatingArchiveRepository archiveRepo,
            UserRepository userRepository,
            ObjectMapper mapper,
            ActorRef<CampaignCoordinator.Command> coordinator,
            Duration askTimeout) {
        return Behaviors.setup(ctx ->
                new ArchiveCoordinator(ctx, archiveId, offers, sharding, archiveRepo,
                        userRepository, mapper, coordinator, askTimeout));
    }

    private final UUID archiveId;
    private final List<OfferListing> offers;
    private final Map<UUID, OfferListing> offersById;
    private final ClusterSharding sharding;
    private final RatingArchiveRepository archiveRepo;
    private final UserRepository userRepository;
    private final ObjectMapper mapper;
    private final ActorRef<CampaignCoordinator.Command> coordinator;
    private final Duration askTimeout;

    private int index = 0;
    private int processedCount = 0;

    private ArchiveCoordinator(
            ActorContext<Command> context,
            UUID archiveId,
            List<OfferListing> offers,
            ClusterSharding sharding,
            RatingArchiveRepository archiveRepo,
            UserRepository userRepository,
            ObjectMapper mapper,
            ActorRef<CampaignCoordinator.Command> coordinator,
            Duration askTimeout) {
        super(context);
        this.archiveId = archiveId;
        this.offers = offers;
        this.offersById = offers.stream()
                .collect(Collectors.toMap(OfferListing::id, Function.identity()));
        this.sharding = sharding;
        this.archiveRepo = archiveRepo;
        this.userRepository = userRepository;
        this.mapper = mapper;
        this.coordinator = coordinator;
        this.askTimeout = askTimeout;

        try {
            archiveRepo.createJob(archiveId);
        } catch (Exception e) {
            context.getLog().error("Failed to create archive job {}: {}", archiveId, e.getMessage());
        }

        askNext();
    }

    @Override
    public Receive<Command> createReceive() {
        return newReceiveBuilder()
                .onMessage(RatingsResult.class, this::onRatingsResult)
                .onMessage(RatingsError.class, this::onRatingsError)
                .build();
    }

    private Behavior<Command> onRatingsResult(RatingsResult msg) {
        try {
            String json = mapper.writeValueAsString(enrich(msg.offerId(), msg.ratings()));
            archiveRepo.insertRating(archiveId, msg.offerId(), json);
            processedCount++;
        } catch (Exception e) {
            getContext().getLog().warn(
                    "Archive {}: failed to write ratings for offer {}: {}",
                    archiveId, msg.offerId(), e.getMessage());
        }
        return askNext();
    }

    // Builds one offer's self-contained snapshot (metadata + ranked usernames), baked in at archive time.
    private ObjectNode enrich(UUID offerId, List<RatedEntry> entries) {
        // entries are already ordered by exam score desc, so the index is the 1-based rank.
        Set<UUID> applicantIds = entries.stream()
                .map(RatedEntry::applicantId)
                .collect(Collectors.toSet());
        Map<UUID, String> usernames = userRepository.findUsernames(applicantIds);

        ObjectNode offerNode = mapper.createObjectNode();
        offerNode.put("offerId", offerId.toString());
        OfferListing offer = offersById.get(offerId);
        if (offer != null) {
            offerNode.put("name", offer.name());
            offerNode.put("seatLimit", offer.seatLimit());
            offerNode.put("university", offer.university());
            offerNode.put("faculty", offer.faculty());
            offerNode.put("speciality", offer.speciality());
            offerNode.put("city", offer.city());
        }
        ArrayNode ratingsArr = offerNode.putArray("ratings");
        for (int i = 0; i < entries.size(); i++) {
            RatedEntry e = entries.get(i);
            ObjectNode r = ratingsArr.addObject();
            r.put("rank", i + 1);
            r.put("applicantId", e.applicantId().toString());
            r.put("username", usernames.getOrDefault(e.applicantId(), ""));
            r.put("examScore", e.examScore());
        }
        return offerNode;
    }

    private Behavior<Command> onRatingsError(RatingsError msg) {
        getContext().getLog().warn(
                "Archive {}: GetRatings failed for offer {}: {}",
                archiveId, msg.offerId(), msg.cause().getMessage());
        return askNext();
    }

    private Behavior<Command> askNext() {
        if (index >= offers.size()) {
            try {
                archiveRepo.completeJob(archiveId, processedCount);
            } catch (Exception e) {
                getContext().getLog().error(
                        "Archive {}: failed to mark job complete: {}", archiveId, e.getMessage());
            }
            coordinator.tell(new CampaignCoordinator.ArchiveComplete(archiveId));
            return Behaviors.stopped();
        }

        OfferListing offer = offers.get(index++);
        EntityRef<OfferCommand> ref =
                sharding.entityRefFor(OfferActor.ENTITY_KEY, offer.id().toString());
        getContext().ask(
                (Class<List<RatedEntry>>) (Class<?>) List.class,
                ref,
                askTimeout,
                replyTo -> new OfferCommand.GetRatings(replyTo),
                (ratings, ex) -> ex != null
                        ? new RatingsError(offer.id(), ex)
                        : new RatingsResult(offer.id(), ratings)
        );
        return this;
    }
}