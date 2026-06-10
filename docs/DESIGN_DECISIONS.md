# Design Decisions & Architectural Rationale

> **Purpose of this document.** This is the design-rationale record for the Seat Allocation
> System. Each entry captures *why* an architectural choice was made, which alternatives were
> rejected, and what the trade-offs are. It is written to be self-contained and citable — it is
> intended to double as source material for an academic / diploma write-up, so it deliberately
> spells out reasoning that production docs usually omit. The authoritative *what* lives in
> [CORE_SPEC.md](CORE_SPEC.md); the executable *how* lives in
> [plan/architecture-hardening-system-1.md](../plan/architecture-hardening-system-1.md).

Each decision is recorded in lightweight **ADR (Architecture Decision Record)** form:
*Context → Decision → Options considered → Consequences / Trade-offs → Academic notes*.

---

## Table of Contents

- [ADR-001 — Separate the identity/auth/registry layer from the computational cluster](#adr-001--separate-the-identityauthregistry-layer-from-the-computational-cluster)
- [ADR-002 — DB-backed auth service with username login](#adr-002--db-backed-auth-service-with-username-login)
- [ADR-003 — Relational offer registry for enumeration](#adr-003--relational-offer-registry-for-enumeration)
- [ADR-004 — Reliable delivery for cascade messages](#adr-004--reliable-delivery-for-cascade-messages)
- [ADR-005 — Quiescence detection via a reconcilable striped aggregate](#adr-005--quiescence-detection-via-a-reconcilable-striped-aggregate)
- [ADR-006 — Archive ratings as JSONB, gated on quiescence](#adr-006--archive-ratings-as-jsonb-gated-on-quiescence)
- [ADR-007 — Endpoint shape: placement status and folded ratings](#adr-007--endpoint-shape-placement-status-and-folded-ratings)
- [ADR-008 — API surface shaped for frontend consumption](#adr-008--api-surface-shaped-for-frontend-consumption)
- [Cross-cutting concept: the "hot path"](#cross-cutting-concept-the-hot-path)

---

## ADR-001 — Separate the identity/auth/registry layer from the computational cluster

**Status:** Accepted (supersedes ALT-007 of the original build plan)

### Context

In the original implementation the `ApplicantActor` is simultaneously the credential store and
the computational unit. Its event journal holds `username`, `activationToken`, `activated`,
`hashedPassword`, and `role` alongside the allocation state (`priorityQueue`, `currentOfferId`).
Login resolves the actor by id, asks `GetState`, and verifies the password in the HTTP layer.

This conflates three concerns inside one actor: **identity** (who you are), **authorization**
(what you may do), and **computation** (the chain-reaction allocation). Consequences observed:

- Login is only possible by **applicant id**, because there is no way to resolve a username to an
  id without enumerating the cluster (Cluster Sharding does not enumerate entities).
- Every auth operation forces the computational actor to be live (or recovered from its journal),
  coupling authentication latency and availability to the allocation cluster.
- There is no admin-account provisioning anywhere, so in practice no `ADMIN` token can be minted.

### Decision

Introduce a thin **relational layer** on the PostgreSQL instance already used for the event
journal. It owns identity, authorization, registry, and archive data. The actor cluster is reduced
to a **pure computational unit** holding only what the chain reaction needs: applicant `id` +
`examScore` + `priorityQueue` + `currentOfferId`, and offer `id` + `seatLimit` + `ratedList`.

The relational layer and the event journal share one database but are **logically distinct**: the
journal is append-only event-sourced state owned by Pekko Persistence; the relational layer is
conventional CRUD/registry tables owned by the application.

### Options considered

| Option | Verdict |
|---|---|
| Keep auth/identity inside the actor journal (status quo) | Rejected — couples auth to the compute cluster; forces id-login; no admin provisioning. |
| Separate relational layer in the same Postgres (chosen) | Accepted — clean separation, no new infrastructure, enables username login + enumeration. |
| A second datastore dedicated to identity | Rejected — extra operational surface for no benefit at this scale. |

### Consequences / Trade-offs

- **Gain:** the cluster does one job; auth and listing no longer touch allocation actors.
- **Gain:** traditional username login and admin provisioning become natural.
- **Cost:** registration now writes to two places (relational row + actor `Initialize`) that are
  not transactionally atomic — see [ADR-002](#adr-002--db-backed-auth-service-with-username-login).
- **Cost:** a small amount of denormalization (e.g. `username` lives in the relational layer, not
  the actor), requiring a join at read time for endpoints like `GET /me`.

### Academic notes

This is a textbook application of the **Single Responsibility Principle** and
**Command/Query Responsibility Segregation (CQRS)** at the architectural level: the write-optimized
event-sourced actors are separated from a read/registry projection in a relational store. Worth
contrasting with the alternative of pushing everything through the actor model "because we have
actors" — the decision shows where the actor model adds value (concurrent, stateful computation)
and where it is the wrong tool (lookups, enumeration, credentials).

---

## ADR-002 — DB-backed auth service with username login

**Status:** Accepted

### Context

Following [ADR-001](#adr-001--separate-the-identityauthregistry-layer-from-the-computational-cluster),
authentication is moved out of the actor. The system needs traditional username/password login,
one-time activation, role-based authorization, and a provisioned admin account.

### Decision

Add a `users` table (`applicant_id` PK, `username` UNIQUE, `password_hash`, `role`, `activated`,
`activation_token`) and an `AuthService` that performs login (by **username**), activation, and
admin seeding via plain JDBC over the existing HikariCP pool. The JWT continues to carry the
applicant UUID as subject and the role as a claim, so every downstream `/me` route still resolves
its actor by id — no change to the authorization model, only to where credentials live.

Registration becomes two steps: (1) insert the `users` row (the UNIQUE constraint is the authority
for username collisions → proper `409`), generating the `applicant_id` and activation token;
(2) send `Initialize(examScore)` to the new `ApplicantActor`.

### Options considered

- **Username uniqueness via a directory actor / projection** — rejected; a relational UNIQUE
  constraint is simpler, atomic, and the natural tool.
- **Two-phase commit / saga across the row insert and the actor init** — rejected as
  over-engineering for an admin-driven, low-concurrency, campaign-setup operation.

### Consequences / Trade-offs

- **Gain:** decoupled, conventional auth; username login; admin seeding at startup.
- **Cost / accepted risk:** the two write steps are **not atomic**. If step (2) fails after step
  (1), a `users` row exists with no actor. Mitigation: order the writes row-first (so username
  uniqueness gates early), return `5xx` on actor-init failure, and make admin registration safely
  retryable (a re-registration with the same username is rejected by the UNIQUE constraint). This
  is acceptable because registration is rare, admin-driven, and not on any hot path.
- **Throughput under concurrent registration:** the auth write (`users` insert) runs over a
  **dedicated HikariCP pool** (`app-relational`, `app.db`), sized independently of the journal's
  Slick pool rather than borrowing an undersized hardcoded one. The original pool was capped at 5
  connections while the journal had 32, so parallel registration serialized through 5 connections and
  throughput collapsed to roughly half the sequential rate. Both pools hit the same Postgres, so their
  sizes (`app.db.max-pool-size` + journal `maxConnections`) are a shared budget kept under
  `max_connections`. The separation means a burst of registrations saturates only the relational pool,
  never the event-persistence path.
- **Relaxed durability was considered for the applicant insert, then reverted after measurement.**
  The hypothesis was that registration was commit/fsync-bound, so the applicant `users` insert was
  briefly run with `SET LOCAL synchronous_commit = off` (per-transaction, reverting on commit so it
  never leaks to a pooled connection). Latency instrumentation then showed registration was **not**
  commit-bound: the server registers an applicant in ~10ms *including* the `Initialize` journal fsync,
  with no queue growth (p99 ~31ms), and Little's Law on the load test (210 req/s × 10.6ms ≈ 2.2
  requests in flight against 64 configured workers) put the ceiling in the **load generator**
  (PowerShell `ForEach-Object -Parallel` runspace overhead), not the database. With no demonstrated
  gain, the relaxation was removed and the insert returned to full durability. The principle stands:
  **durable by default; relax a write only when measurement proves it is both the bottleneck and safe
  to relax.** The asymmetry that would have governed such a choice is retained as the future rule —
  applicant registration is self-correcting (a lost row surfaces as a failed login → re-register),
  whereas offer registration (fire-and-forget) and the ratings archive (write-once, non-regenerable —
  async commit could even let `completeJob` mark a job COMPLETE over unflushed `insertRating` rows, a
  silent partial archive) are not. `fsync = off` (corruption risk) is never on the table — only
  `synchronous_commit`, which preserves consistency and risks at most the most recent commits.

### Academic notes

Two **separate axes** meet on the registration path, and the design treats them independently:

- **Correctness (atomicity).** The two-step write (`users` insert, then actor `Initialize`) is *not*
  atomic, and we accept a documented failure mode rather than pay for distributed atomicity. This is
  justified by the **per-applicant** profile: each registration is human-in-the-loop and a retry with
  the same username is rejected by the UNIQUE constraint, so a torn write is self-healing in practice.
  A clean "consistency vs. complexity" example.
- **Throughput (concurrency).** Registration is low-concurrency *per applicant* but **highly bursty in
  aggregate** — at campaign start, nation-wide applicants register in a spike. That is a capacity
  concern, not a correctness one, and it is handled separately by giving the relational layer its own
  sized connection pool (see ADR-002 Consequences) so the burst does not serialize behind an
  undersized pool or starve event persistence on the shared Postgres.

The instructive point is that these two axes are **orthogonal**: relaxed consistency is the right call
*because* each registration is individually low-stakes and human-driven, while pool sizing is the right
call *because* the aggregate is bursty — conflating "low concurrency" across both axes (as the original
note did) is the mistake that left the path with a 5-connection pool.

---

## ADR-003 — Relational offer registry for enumeration

**Status:** Accepted (supersedes the "no list-all endpoints" stance of the original spec)

### Context

Cluster Sharding cannot enumerate entities, so there was originally no way to list all offers. The
product now needs `GET /offers`. Requirement: list offers **without iterating the cluster** and
**without heavy full-state loads** into SQL.

### Decision

Write an `offers` registry row (`id`, `name`, `seat_limit`) at registration time. Offer metadata is
**immutable for the campaign lifetime** (no deletes, fixed seat limit), so a synchronous insert at
registration is cheap and always consistent. `GET /offers` becomes a plain `SELECT`. The **dynamic**
rated list is *never* stored here — it is read from the `OfferActor` only when a single offer is
fetched (see [ADR-007](#adr-007--endpoint-shape-placement-status-and-folded-ratings)).

### Options considered

| Option | Verdict |
|---|---|
| Registry row written at registration (chosen) | Accepted — O(1) write of immutable metadata, trivial listing, zero actor load. |
| Pekko Persistence Query / tagged-event projection | Rejected — eventual consistency and machinery unjustified for immutable metadata. |
| Iterate the cluster on demand | Rejected — impossible (no enumeration) and would load every actor's full state. |

### Consequences / Trade-offs

- **Gain:** cheap, always-consistent listing; foundation for the archive (ADR-006 iterates the
  registry, not the cluster).
- **Cost:** the registry duplicates immutable metadata already implied by the actor's `Registered`
  event. Accepted because the data never changes, so the two can never diverge.

### Academic notes

Illustrates the **read-model / projection** half of CQRS, and the principle that *immutable* data
can be safely denormalized without the consistency headaches that mutable duplication causes.

---

## ADR-004 — Reliable delivery for cascade messages

**Status:** Accepted (mandatory; retracts the original "single-node, at-most-once is fine" assumption)

### Context

The chain reaction propagates via fire-and-forget `tell` (`ApplyForOffer`, `RemoveFromRatings`).
Pekko `tell` is **at-most-once**. The original spec assumed a single-node
deployment, under which the only loss window is a process crash. The actual deployment target is
**multi-node within one region** (chosen for HA / failover — a founding reason for using actors).

Under a multi-node deployment, cross-node messages can be lost not only on crash but on **network
partition / link failure**. A lost cascade message silently violates the system's core invariant:
e.g. an applicant evicted from an offer whose `RemoveFromRatings` never arrives believes they are
still placed, and the freed seat is never refilled. No after-the-fact check can detect this,
because the sender believes it sent and the receiver never knew.

### Decision

Make the two cascade messages reliable with an **application-level durable outbox** co-located in
each event-sourced entity, riding on the journal the entities already use:

- **Atomic durable send.** When a handler would have `tell`-ed a cascade message, it instead
  persists an `OutboxEnqueued` event **in the same `persist(...)` as the domain events that justify
  the send**. The send is therefore durable, and atomic with the state change that produced it — a
  crash cannot leave "state changed but message lost" or vice-versa.
- **Redelivery until acked.** A resend timer re-sends each unacknowledged entry to its destination
  `EntityRef` until the destination acknowledges; **at most one entry is in flight per destination
  at a time** (the next is released only once the previous is acked), giving a strict per-producer,
  per-destination order. Unacked entries are replayed from the journal on entity restart, so they
  survive crashes.
- **Consumer-side dedup.** Each entity keeps a persisted `lastProcessedSeqNr` per producer.
  A redelivered (already-processed) message advances nothing and is simply re-acked; a fresh one is
  processed (its domain events persisted), the watermark advanced, and then acked. This yields
  effectively **exactly-once *processing*** and closes the latent `ApplyForOffer` non-idempotency.
- **Ack-after-persist.** The acknowledgement is sent only *after* the triggered domain events are
  persisted, so "acked" provably means "durably processed."

The HTTP request/response messages (`Initialize`, `GetRatings`, `GetStatus`, priority add)
stay on the plain ask pattern, untouched — the HTTP client is the retrier there, so
they need neither the durable layer nor any change to the entity's command protocol.

#### Why not Pekko's built-in reliable delivery

The natural first choice was Pekko's reliable delivery for sharded entities
(`ShardingProducerController` + `ShardingConsumerController` + an event-sourced
`DurableProducerQueue`). It was **rejected after design review** for a concrete, structural reason:
`ShardingConsumerController.create(...)` returns a `Behavior<ConsumerController.SequencedMessage<A>>`,
i.e. wrapping an entity as a reliable consumer **retypes its entire sharded region** from
`EntityTypeKey<Command>` to `EntityTypeKey<SequencedMessage<Command>>`. An entity instance belongs
to exactly one region, and that region then accepts **only** `SequencedMessage` — which only the
producer machinery can construct. Every ask-pattern read and write (`GetRatings`, `Initialize`,
priority add, `/me`) would have to be funnelled through a `ShardingProducerController` too,
and reliable delivery is one-way (its confirmation is `Done`, not a domain reply), so the queries
could not get their answers back. The framework's reliable delivery is built for **producer→worker
pipelines**, not for a **mesh of stateful entities that also answer queries** — which is exactly our
topology. Forcing it on the domain entities would also have meant weaving the producer
demand/`RequestNext` flow-control protocol into the event-sourced command handlers (buffering
send-intents until demand is granted), the single most error-prone part of that API.

The outbox delivers the *same guarantees* (at-least-once, durable across crash/partition,
consumer-side dedup → exactly-once processing) while keeping the ask path plain, and it reuses the
journal already present — no producer/consumer controllers, no second durable-queue persistence id,
no flow-control protocol in the handlers.

### Options considered

| Option | Verdict |
|---|---|
| Keep at-most-once `tell` | Rejected — silently corrupts allocations under normal multi-node network behaviour; unacceptable at this assurance grade. |
| Pekko `Sharding{Producer,Consumer}Controller` + `DurableProducerQueue` | Rejected — retypes the sharded region to `SequencedMessage<Command>`, forcing every ask-pattern endpoint through one-way producer machinery that cannot carry replies; a pipeline tool applied to a query-serving entity mesh. (Its `RequestNext` flow-control would also have to be woven into the event-sourced handlers.) |
| Application-level durable outbox on the existing journal (chosen) | Accepted — same delivery/processing guarantees; keeps the ask path plain; reuses the journal; and provides exactly the persisted send/ack lifecycle the in-flight counter (ADR-005) needs. |

### Consequences / Trade-offs

- **Gain:** the core invariant holds under crash and partition; the ask-pattern endpoints are
  completely undisturbed; the latent `ApplyForOffer` non-idempotency is closed by the dedup
  watermark. The same persisted enqueue/ack lifecycle is the substrate ADR-005's counter rides on.
- **Cost (hot path):** each cascade hop now carries a journal persist on send (`OutboxEnqueued`), an
  ack round-trip, and a journal persist on ack (`OutboxAcked`) — materially lower throughput than
  fire-and-forget. Within one region this is low-millisecond and bounded; it is a deliberate
  **throughput-for-correctness trade**, applied surgically to only the two cascade messages.
- **Cost (complexity, and the honest trade vs. the framework):** the outbox is **hand-written**
  rather than framework-provided, so its correctness is our responsibility — atomic enqueue with the
  domain events, in-order single-in-flight per destination, the dedup watermark, idempotent ack.
  This is the classic "don't re-implement the framework" caution; we accept it here because the
  framework's version does not fit a query-serving entity mesh without breaking the rest of the
  system, and because the logic is small enough to isolate (in a `CascadeOutbox` helper) and
  exhaustively unit-test.

### Academic notes

Strong material on **delivery semantics** (at-most-once vs. at-least-once vs. exactly-once) and the
distinction between *delivery* and *processing* guarantees. Note especially that Pekko's **default
is at-most-once on purpose** — durable, reliable delivery is opt-in because per-message durability is
expensive and most actor traffic is high-volume and loss-tolerant. The engineering skill is applying
reliability *selectively* where correctness justifies it, not globally.

The richer lesson, though, is the **fit between a framework primitive and the system's topology**.
Pekko's reliable delivery is a production-grade implementation of at-least-once with flow control,
but it encodes an assumption — a producer→consumer *pipeline* — that does not hold for a mesh of
sharded, stateful, query-serving entities; adopting it would have forced a `SequencedMessage`-typed
region and dragged the whole query surface through it. The chosen outbox is the **transactional /
journal-backed outbox** pattern (well known from event-driven microservices): because the entity is
already event-sourced, the outbox is "free" durability and atomic-with-state by construction. This is
a concrete case study in *recognising when a built-in is the wrong shape* and falling back to a small,
well-understood pattern that fits — the opposite mistake from hand-rolling something the framework
already does well. Both failure modes (blindly adopting the built-in; needlessly hand-rolling) are
worth contrasting explicitly in a write-up.

---

## ADR-005 — Quiescence detection via a reconcilable striped aggregate

**Status:** Accepted

### Context

Before archiving (ADR-006), the system must be **provably quiescent**: no cascade messages in
flight and all rated lists settled. The deployment is multi-node with links that are normally fast
but can blip or partition. The assurance grade is high (governmental). A *heuristic* "looks quiet"
signal is unacceptable.

This is, formally, a **distributed termination-detection** problem.

### Decision

Quiescence is detected as a **two-phase** operation, anchored to the durable state of the reliable-
delivery layer (ADR-004):

1. **Freeze inputs.** A cluster-singleton `CampaignCoordinator` state machine
   (`ACTIVE → FREEZING → QUIESCENT → ARCHIVING → ACTIVE`) flips a cluster-wide frozen flag. While
   frozen, mutation routes return `423 Locked`; reads stay open. No *new* cascade can start.
2. **Drain to zero in-flight.** Maintain a **striped, reconcilable in-flight aggregate** following the
   **Dijkstra–Scholten weighted reference-counting** discipline: an outbox entry is "registered" the
   moment its `OutboxEnqueued` persists (ADR-004) and "deregistered" only when its `OutboxAcked`
   persists (the durable record that the consumer confirmed processing). Rather than emit fragile
   `+1`/`-1` deltas across the entity→stripe boundary, each producer periodically **publishes its full
   current outstanding set** to a co-located stripe, which stores it under a per-producer
   last-writer-wins **version** (`producerId → (version, Set<seqNr>)`). Global in-flight = the sum of
   `|set|` over all stripes. The stripe is a **rebuildable aggregation cache**, not a second source of
   truth — its durable backing *is* the entities' outboxes — so it tolerates loss, reorder, and crash:
   any drift is overwritten by the next publish. After freeze the union of outstanding sets only
   shrinks; a stable 0 (held longer than one publish interval) declares `QUIESCENT`.

### Options considered

| Option | Hot-path cost | Guarantee (no crash) | Guarantee (crash / partition) | Spans nodes | Verdict |
|---|---|---|---|---|---|
| **Journal-offset probe** — poll `MAX(ordering)` until stable for a window | none | heuristic | none | yes | **Rejected** — a quiet-window guess; a slow link or entity recovery can produce a false "quiescent". Unacceptable at this grade. |
| **Global counter actor** (increment on fire, decrement on deliver) | high (central mailbox) | exact* | none (volatile) | no (single actor, single JVM state) | **Rejected** — re-creates the central hot-path bottleneck the design removed; not crash-safe. |
| **In-memory delta counter** (increment/decrement, no rebuild) | low | exact* | none (volatile, unrecoverable) | **no** (per-JVM memory) | **Rejected** — does not span nodes; lost on crash with no recovery path. |
| **Reconcilable striped aggregate over the outbox lifecycle** (chosen) | low (change-driven publishes; no per-update journal write) | exact | correct (re-derivable from durable outboxes; self-heals) | yes | **Accepted** — exact, partition-correct, and cheap at scale. |

\* "exact" only with the register-before-deregister discipline; naive increment/decrement can flicker
to 0 mid-cascade and falsely report termination.

> **Why the chosen aggregate is *not* the rejected in-memory counter.** The rejected option was an
> in-memory *delta* counter with no recovery path — a node crash loses its contribution forever. The
> chosen aggregate is a **rebuildable cache**: the durable truth lives in the entities' outboxes
> (ADR-004), and each producer continuously republishes its absolute outstanding set, so a lost
> update, a reordered update, or a crashed stripe **self-heals within one publish interval**. That
> reconcilability is exactly what the delta counter lacked, and it lets the aggregate be cheap
> (lazily-persisted actor, or a DistributedData `LWWMap` with no journal writes) without sacrificing
> the durable, partition-correct guarantee.

### Why the chosen option is correct *by construction* (not by luck)

Because "in flight" is defined as **enqueued-but-not-yet-acked in the durable outbox** (ADR-004),
a slow or severed link cannot produce a false zero: the unacked entry keeps the counter above
zero until it is *actually* acknowledged as processed. A partition simply holds the count above zero
until it heals, at which point the outbox's redelivery completes the message and the count
decrements. This is the property the heuristic probe could never provide, and the reason the
multi-node topology made the probe (and the in-memory counter) untenable.

### Consequences / Trade-offs

- **Gain:** an exact, partition-correct quiescence signal; the same machinery yields operational
  visibility into in-flight work.
- **Cost / scale (the decisive tuning):** the aggregate is designed to scale with **cascade volume**,
  not actor count. Publishes are **change-driven and emitted only while a producer's outbox is
  non-empty**, so the tens of thousands of idle entities cost nothing; and because the stripe is a
  rebuildable cache it need **not** persist per update (no added journal writes on the hot path). A
  naive alternative — every entity reporting every tick, persisted per update — would scale with actor
  count and roughly double ADR-004's journal load; that is explicitly rejected.
- **Asymmetric failure bias:** an **undercount is catastrophic** (a false 0 → a snapshot of a
  non-settled system), an overcount is merely a delayed/aborted archive. The reconcilable design is
  biased accordingly: it never trusts a delta and always re-derives from the durable outboxes, so it
  cannot sit at a false 0 — any genuine in-flight entry republishes within one interval (hence the
  drain watcher requires a stable 0 held **longer than** the publish interval).
- **Cost (complexity):** the **aggregation across a dynamic, distributed set of producers** and the
  singleton FSM are the largest pieces of custom engineering and carry the most test risk.
- **Explicit failure mode:** if drain stalls (a node holding unacked outbox entries is
  unreachable), the coordinator times out and **aborts the archive with an explicit error** rather
  than snapshotting a non-quiescent system. No silent half-correct archive.

### Important scoping note

Neither of these layers is a turn-key framework feature. **Pekko supplies the primitives** — Event
Sourcing (durable persists), cluster sharding (`EntityRef` routing), cluster singleton, and
DistributedData — but both the **durable outbox** (ADR-004) and the **quiescence detector** (the
reconcilable striped aggregate, its cross-node aggregation, and the freeze/drain coordinator) are
**custom** code built on those primitives. Crucially, the two are *one* substrate viewed from two
sides: the outbox's `pending` set *is* the in-flight set the aggregate reports, so the quiescence
accounting is almost free given the outbox already exists. What the framework does *not*
provide at any layer is a global "is the whole system settled?" signal — that is the part this design
contributes.

### Academic notes

Rich material: maps a real engineering need onto the classical **distributed termination-detection**
literature (Dijkstra–Scholten weighted reference counting; contrast with Chandy–Lamport snapshots).
The comparison table is a ready-made "evaluation of alternatives" section. The central insight worth
foregrounding: **coupling the correctness mechanism (delivery) with the observability mechanism
(in-flight count) so a single durable substrate provides both** — they are the same problem viewed
from two sides.

### Addendum (2026-06-10) — concrete realisation of the striped aggregate

The decision above fixes the *shape* (a reconcilable, versioned, striped aggregate) but left the
physical realisation open ("lazily-persisted actor, or a DistributedData `LWWMap`"). It is now
realised, and the earlier single-local-actor placeholder is replaced. The stripes were, until now,
purely conceptual: 32 buckets keyed by `producerId % 32` but all held in **one local actor per node**,
which is *correct only on a single node* — on multiple nodes each node had its own counter and the
singleton read only its own, an undercount → false-quiescence bug. The version/LWW guard was always
real; only the distribution was missing.

**Chosen: one logical counter as `STRIPE_COUNT` sharded entities, queried by pull (scatter-gather).**
Each stripe is a sharded entity (`InFlightCounter.ENTITY_KEY`, entity id `"0".."31"`); a producer
routes its `Reconcile` to `stripeRefFor(producerId)` — its own fixed stripe. The stripes are
**in-memory** (no journal), so they remain a rebuildable cache that self-heals via the backstop
re-report. At drain time the coordinator spawns a **transient aggregator** (`totalAggregator`) that
asks all 32 stripes for partial counts and sums them; an unavailable stripe yields an explicit
**`-1` "incomplete" sentinel** that the drain watcher treats as *not drained* (overcount-biased,
never a silent undercount). Producers now hold a `RecipientRef` to their stripe, so an `EntityRef`
works in production and a plain test ref still works in tests.

| Realisation | Verdict |
|---|---|
| **Sharded-entity-per-stripe + pull scatter-gather** (chosen) | **Accepted** — authoritative reads (ask the real holder), single-writer-per-stripe LWW reused verbatim, bounded constant fan-out (32). The read is **rare, cold, and off the hot path** (once per `resend-interval`, only while `FREEZING`, ≈ once per campaign), so paying a fan-out there to keep the *write* path distributed and the reader *stateless* is the right asymmetry. |
| DistributedData `LWWMap` keyed by `producerId`, custom clock = `outboxVersion` | **Rejected** — elegant (the CRDT merge *subsumes* the version guard, reads are O(1) local) but **eventually consistent**: gossip lag can momentarily miss a just-added seqNr → **undercount → false quiescence**, the one fatal direction. Trades the design's safety margin for read speed that the cold query never needed. Strong fit only if reads were hot (e.g. a live metrics gauge). |
| Option A but **push** partial sums to the singleton (reader keeps a running sum, local read) | **Rejected** — *seemed* strictly better but isn't: it rebuilds the **central funnel** the stripes removed (every outbox change now pushes to one actor, continuously, scaling with cascade volume), reintroduces **staleness/undercount** (needs its own per-stripe LWW on the pushes), and needs a **failover resync handshake** (the running sum is lost when the singleton moves, whereas pull is stateless and authoritative on its first poll). It optimises the cheap, rare read at the expense of the continuous write path and recovery — backwards for this workload. |

The deciding axis is the **asymmetry of failure** (undercount catastrophic, overcount benign) meeting
the **access pattern** (write-heavy, read-cold): both favour an authoritative-read sharded aggregate
over a faster eventually-consistent CRDT, even though the CRDT more elegantly folds the version guard
into its merge lattice. If a load test ever shows the 32-way fan-out matters, the push variant is the
documented escape hatch — not the default.

---

## ADR-006 — Archive ratings as JSONB, gated on quiescence

**Status:** Accepted

### Context

When a campaign stabilizes, all rated lists must be dumped to traditional storage for reporting.
This happens roughly once per campaign and is a heavy operation. It must reflect an **accurate,
settled** state.

### Decision

Add a `rating_archives` table with a **`jsonb`** column holding each offer's serialized rated list
(plus `offer_id`, `archived_at`, a campaign/run label). A transient `ArchiveCoordinator` worker
(off the hot path) iterates the **offer registry** (ADR-003), asks each `OfferActor` for
`GetRatings`, and writes the snapshots. The archive is **gated on `QUIESCENT`** (ADR-005) and
triggered by `POST /admin/archive`, which returns `202` with a job handle and runs asynchronously.

### Options considered

- **Normalize each rated entry into relational rows** — rejected; far more expensive to write than
  serializing the list once, and the data is read rarely and as a whole. `jsonb` keeps write cost
  low while remaining queryable for reports.
- **Archive without a quiescence gate** — rejected; would capture mid-cascade, inconsistent state.
- **Archive synchronously inside the HTTP request** — rejected; it is a heavy fan-out; async with a
  job handle is the correct shape.

### Consequences / Trade-offs

- **Gain:** cheap, correct, point-in-time snapshots; reporting decoupled from the live cluster.
- **Cost:** depends on ADR-005 being in place (the gate) and ADR-003 (the registry to iterate).
- **Note:** `jsonb` over normalized rows trades ad-hoc relational query power for write cheapness —
  the right trade for write-once / read-rarely report data.

### Academic notes

A concrete instance of **matching storage representation to access pattern** (write-once, read-as-
a-whole → document/JSONB beats normalization), and of **gating a global operation on a consistency
barrier** — the archive is only meaningful at a quiescence point, tying ADR-005 and ADR-006
together.

---

## ADR-007 — Endpoint shape: placement status and folded ratings

**Status:** Accepted — *partially superseded by [ADR-008](#adr-008--api-surface-shaped-for-frontend-consumption)*: the offer reads below were later made **public** (not "any authenticated"), and the `GET /offers/{id}` / `GET /me` response shapes were **enriched** (rank + username, offer metadata, offer names on priorities). The decisions recorded here stand; ADR-008 documents the revisions.

### Context

Two endpoint issues: (a) `GET /me` returns only the profile — not the applicant's current placement
or whether they are in any rated list — and it leaks the `activationToken`; (b) the standalone
`GET /offers/{id}/ratings` is an awkward split from the offer resource.

### Decision

- **`GET /me`** becomes a join: profile fields (`username`, `examScore`) from the relational layer
  plus **placement status** from the actor (`currentOfferId`, the priority list with the active
  placement flagged, and an `unplaced` boolean). The `activationToken` is removed from all
  responses.
- **`GET /offers/{id}`** (any authenticated role) returns offer metadata *and* its current rated
  list: `{ id, name, seatLimit, ratings: [...] }` — metadata from the registry, ratings from the
  actor. The standalone `GET /offers/{id}/ratings` and the admin-only `GET /admin/offers/{id}` are
  **removed**. `GET /offers` (list, metadata only — no ratings, to stay cheap) is added (ADR-003).

### Options considered

- **Add placement as a separate `/me/status` endpoint** — rejected; placement is core to "who am
  I" and belongs in the principal resource.
- **Keep `/offers/{id}/ratings` for cache granularity** — rejected; the rated list is the
  interesting content of an offer, so folding it in is the natural REST resource shape.

### Consequences / Trade-offs

- **Gain:** intuitive resource model; no token leakage; one round trip for offer + ratings.
- **Cost:** `GET /offers/{id}` now touches the actor (for ratings) where the registry alone would
  not suffice — acceptable, since a single-offer fetch is a reasonable place to pay one ask.

### Academic notes

Minor but worth a sentence on **REST resource modelling** (sub-resources vs. embedded
representations) and on **not leaking secrets in representations** (the activation-token leak).

---

## ADR-008 — API surface shaped for frontend consumption

**Status:** Accepted (extends and, on two points, revises ADR-007)

### Context

With the core architecture settled, the API was reviewed for buildability of a frontend (modelled
loosely on the public admission portal **edbo.gov.ua**). Four rough edges surfaced — all on the HTTP
edge / relational registry, none in the computational cluster:

1. **Redundant endpoint.** `GET /me/priorities` returned a strict subset of `GET /me`'s `priorities`
   array — an artefact of incremental construction.
2. **Undiscoverable endpoint.** `GET /admin/applicants/{id}` existed with no applicant *listing*
   anywhere, so a client had no way to learn an id; it was dead weight.
3. **Id-only payloads.** Rated entries were `{ applicantId, examScore }` — raw UUIDs with no
   human-readable label and no explicit rank; and `/me` priorities referenced offers by id only,
   forcing a frontend into N follow-up lookups to render a list.
4. **Thin offers + auth-gated reads.** Offers carried only `name`/`seatLimit` (no basis for browsing
   or filtering), and the offer reads required a JWT even though a public competition list is the
   natural shape for an admission portal.

### Decision

- **Remove** `GET /me/priorities` (priority API becomes POST-only) and `GET /admin/applicants/{id}`.
- **Enrich responses with display data + rank, via batched lookups:**
  - `GET /offers/{id}` rated entries become `{ rank, applicantId, username, examScore }`, where `rank`
    is the 1-based position in the descending-by-score list and `username` is resolved by **one**
    `WHERE applicant_id = ANY(?)` query against the `users` table (`UserRepository.findUsernames`).
  - `GET /me` priority entries gain `offerName` + `seatLimit`, resolved by **one**
    `WHERE id = ANY(?)` query against the offer registry (`OfferRegistryRepository.findByIds`).
- **Add edbo-style offer metadata** — `university`, `faculty`, `speciality`, `city` — and **server-side
  filtering + pagination** on `GET /offers` (`ILIKE` partial match on those columns, `LIMIT/OFFSET`,
  response envelope `{ items, page, size, total }`).
- **Make `GET /offers` and `GET /offers/{id}` public** (no JWT).
- **Keep the cluster pure (the load-bearing constraint).** The new metadata lives **only** in the
  relational registry. Because the `OfferActor` journals the shared computational record via
  `OfferEvent.Registered`, the metadata is given its **own** registry/API model (`OfferListing`) and the
  actor's `Offer` record is left minimal (`id, name, seatLimit`). The actor never learns
  `university/faculty/speciality/city`, and no event/command contract on the hot path changes.

### Options considered

- **Field placement — widen `model/Offer` vs. a separate `OfferListing`** — widening was rejected: it
  would push registry-only data into the event-sourced contract and force the actor to carry null
  metadata, violating ADR-001 ("cluster = pure computation"). The split model is the clean choice.
- **Filtering/pagination — server-side vs. client-side** — client-side was rejected (re-ships the whole
  registry on every load, does not scale). Server-side `ILIKE` + `LIMIT/OFFSET` on the registry is cheap
  and never enumerates the cluster (consistent with ADR-003). Keyset/cursor pagination was deferred —
  offset is adequate for the catalogue size and simpler for a client to consume.
- **Enrichment — per-row vs. batched lookup** — per-row was rejected (N queries per request). A single
  `ANY(?)` batch keeps each enriched response to one extra query, off the hot path entirely.
- **Public-list identity — username vs. real name vs. anonymised code** — `username` + score + rank was
  chosen for the simplest path to human-readable lists. Real edbo anonymises applicants with
  pseudonymous codes; that remains a drop-in alternative (no schema change) if privacy requirements
  change — see the trade-off below.

### Consequences / Trade-offs

- **Gain:** a frontend can render priority lists and competition lists directly, browse/filter offers,
  and read them without auth — no redundant or dead endpoints.
- **Privacy trade-off (explicit):** public rated lists now expose each competing applicant's `username`
  and `examScore`. This is an accepted decision for this system; it is reversible to anonymised
  identifiers without a schema change, since the display label is resolved at read time, not stored on
  the entry.
- **Cost:** two new batched queries (one for offer-detail usernames, one for `/me` offer names) and the
  filtered list/count query — all single round-trips against the registry/users tables, none on the
  cascade hot path; the cluster is never enumerated.
- **Scope discipline:** zero change to allocation logic, the cascade/outbox, or quiescence; the entire
  change lives in `api/`, `api/dto/`, `persistence/`, and the `offers` schema.

### Academic notes

A clean illustration of **API design as a separate concern from domain computation**: the read model
served to clients (display names, rank, descriptive metadata, pagination) is deliberately *not* the
write/computation model (the actor's minimal `Offer`). The `OfferListing`-vs-`Offer` split is a small
instance of **CQRS-style read/write model separation**, and the batched-lookup enrichment is the
**N+1-query avoidance** pattern applied at the API boundary. The public-list identity choice is a
concrete **utility-vs-privacy** trade-off with a named reversible alternative.

---

## Cross-cutting concept: the "hot path"

Several decisions above turn on the notion of the **hot path**, defined here for the write-up:

> The hot path is the **chain-reaction cascade** — the sequence of messages
> (`ApplyForOffer → ApplicantEvicted → RemoveFromRatings → ApplyForOffer → …`) triggered by a
> single user action. Code "on the hot path" runs **once per cascade message**, so its cost is
> multiplied by total message volume.

Two consequences recur:

1. **A single central actor on the hot path is a throughput ceiling.** An actor processes its
   mailbox with one thread at a time; routing every cascade message through one actor serializes the
   whole system through that mailbox. This is why the original design deleted the manager actors
   (going peer-to-peer via `EntityRef`), and why the **global counter actor** (ADR-005) was
   rejected.
2. **Per-message durability is expensive but sometimes necessary.** Reliable delivery (ADR-004)
   deliberately adds hot-path cost — durable per-message bookkeeping — in exchange for correctness,
   applied *only* to the two cascade messages, never globally. The quiescence aggregate (ADR-005)
   rides on that same outbox lifecycle and is deliberately kept cheap (change-driven, rebuildable,
   no per-update journal write) so it adds no further per-message durability.

This concept is the connective tissue of the architecture and a good organizing theme for an
academic discussion of the design.