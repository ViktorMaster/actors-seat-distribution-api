# Seat Allocation System — Documentation

> **Architecture revision in progress.** This spec describes the **target** architecture after the
> hardening initiative tracked in
> [plan/architecture-hardening-system-1.md](../plan/architecture-hardening-system-1.md). The cluster
> is a pure computational unit; identity/auth/registry/archive live in a relational layer; the chain
> reaction is reliably delivered; and snapshots are gated on a provable quiescence point. The *why*
> behind each decision (with rejected alternatives and trade-offs) is recorded in
> [docs/DESIGN_DECISIONS.md](DESIGN_DECISIONS.md).

## Table of Contents

1. [Overview](#1-overview)
2. [Roles & Actors (Human)](#2-roles--actors-human)
3. [Core Concepts](#3-core-concepts)
4. [Actor System](#4-actor-system)
    - 4.1 [Core Actors](#41-core-actors)
    - 4.2 [Cluster Sharding](#42-cluster-sharding)
    - 4.3 [Core Messages](#43-core-messages)
    - 4.4 [Chain Reaction](#44-chain-reaction)
5. [Application Lifecycle](#5-application-lifecycle)
6. [Web API](#6-web-api)
    - 6.1 [Authentication & Authorization](#61-authentication--authorization)
    - 6.2 [Admin Endpoints](#62-admin-endpoints)
    - 6.3 [Applicant Endpoints](#63-applicant-endpoints)
    - 6.4 [Public / Shared Endpoints](#64-public--shared-endpoints)
7. [Persistence](#7-persistence)
8. [Technology Stack](#8-technology-stack)
9. [Code Organization](#9-code-organization)

---

## 1. Overview

A concurrent, actor-based seat allocation system modelled after real-world competitive admission processes (e.g. university programme enrollment). Applicants are assigned a ranked list of offers (programmes, slots) by administrators. The system continuously and automatically maintains each offer's rated list — a ranked set of the top-scoring applicants within its seat limit — reacting in real time whenever the competitive landscape changes.

The fundamental guarantee of the system is that every applicant is always placed at their highest achievable priority given the current state of all offers. This invariant is maintained automatically through a chain-reaction mechanism driven by the actor system, without any manual intervention.

The system models a single admission **campaign**. Once the campaign begins, administrators register applicants and offers; no entity is ever deleted mid-campaign. This simplification ensures the event journals remain append-only and actor identities are permanent for the campaign lifetime.

---

## 2. Roles & Actors (Human)

### Administrator

An educational administrator who populates the system at the start of a campaign. Administrators do not participate in the allocation process itself.

**Capabilities:**
- Register applicants and set their exam score
- Register offers and set their seat limit
- View all offers and their rated lists
- Trigger and monitor a ratings archive

### Applicant

A candidate seeking a seat in one or more offers. Applicants are created by administrators; they activate their own accounts independently.

**Capabilities:**
- Activate their account
- Add offers to their own priority list
- View all offers and their current rated lists

---

## 3. Core Concepts

### Offer

An opportunity with a finite number of seats (the **seat limit**). At any point in time, an offer holds a **rated list** — an ordered collection of the highest-scoring applicants currently competing for it, capped at the seat limit. Being on a rated list means the applicant is currently "passing" for that offer.

In addition to its computational fields (`name`, `seatLimit`), an offer carries descriptive **metadata** for browsing and filtering — `university`, `faculty`, `speciality`, `city` (edbo-style). This metadata lives only in the relational registry (§7) and is never part of the actor's event-sourced state.

### Applicant

A candidate with a fixed **exam score** and an ordered **priority list** of offers. The priority list expresses preference: priority 1 is the most desired offer, priority 2 is the fallback, and so on.

### Priority List

An ordered list of offers maintained by the applicant. The system always tries to place the applicant at their highest possible priority. The priority list is a dynamic, ordered structure — it must efficiently support:
- Retrieval of the current top priority
- Removal of an arbitrary entry (when the applicant is displaced and that offer is dropped from the queue)

A **TreeSet with a composite comparator `(priorityIndex, offerId)`** is used, giving O(log n) insertion and O(log n) arbitrary removal — important because displacement may remove a non-head element.

### Rated List

The ordered list of currently passing applicants for a given offer, sorted descending by exam score, bounded by the offer's seat limit. When a new applicant enters and the list is full, the lowest-ranked applicant is displaced. The rated list must efficiently support:
- Insertion with automatic ordering by score
- Identification and removal of the minimum (lowest-scoring) entry when the list overflows

A **TreeSet with a composite comparator `(examScore desc, applicantId)`** is used, giving O(log n) insertion and O(log n) eviction of the weakest entry via `last()`.

---

## 4. Actor System

The system is built on **Apache Pekko Typed Actors**. All allocation logic lives inside actors; no allocation state is shared across thread boundaries.

### 4.1 Core Actors

#### `ApplicantActor`

One instance per registered applicant. **A pure computational unit** — it holds *only* allocation
state: the applicant `id`, `examScore`, the priority queue, and `currentOfferId`. Identity and
credentials (`username`, `password`, `activation`, `role`) live in the relational auth layer
(§7), **not** in this actor or its journal.

**Responsibilities:**
- Maintains the applicant's priority queue (TreeSet) of pending offers
- When not currently placed in any offer, sends `ApplyForOffer` to the top-priority offer (resolving the offer's `EntityRef` from its id)
- Upon receiving `RemoveFromRatings`, discards the current top priority and re-evaluates: if the next priority exists, sends `ApplyForOffer` to it; otherwise the applicant is unplaced with no remaining options
- Answers `GetStatus` with its current placement (current offer + priority list) for the `/me` endpoint

#### `OfferActor`

One instance per registered offer. Owns the offer's rated list.

**Responsibilities:**
- Maintains the offer's rated list (bounded TreeSet, ordered by exam score descending)
- On receiving `ApplyForOffer`: inserts the applicant; if the list exceeds the seat limit, evicts the lowest-scoring entry and sends `RemoveFromRatings` **directly** to that applicant (resolving its `EntityRef` from `applicantId`) — no central hop
- Responds to `GetRatings` queries with the current snapshot of the rated list

**Note on direct messaging:** Because Cluster Sharding gives every entity a location-transparent, restart-stable `EntityRef`, an `OfferActor` reaches a displaced applicant (and an `ApplicantActor` reaches an offer) simply by resolving the target's `EntityRef` from its id. No actor reference is cached or carried in messages, and no re-registration is needed after restart.

### 4.2 Cluster Sharding

There are no manager actors. **Apache Pekko Cluster Sharding** owns entity lifecycle:
- It creates an entity actor on demand the first time a message is addressed to a given id, and can passivate idle entities and re-create them later.
- It routes every message to the correct entity by id, across the cluster, so callers never hold or cache a raw `ActorRef`.
- It supplies an `EntityRef<Command>` for any `(EntityTypeKey, id)`, which is location-transparent and stable across entity restart/relocation.

Each entity type is registered once at startup:

```
ClusterSharding.get(system).init(Entity.of(ApplicantActor.ENTITY_KEY, ctx -> ApplicantActor.create(ctx.getEntityId())));
ClusterSharding.get(system).init(Entity.of(OfferActor.ENTITY_KEY,     ctx -> OfferActor.create(ctx.getEntityId())));
```

Callers (the HTTP layer and the entities themselves) address an entity with:

```
EntityRef<OfferCommand> offer = ClusterSharding.get(system).entityRefFor(OfferActor.ENTITY_KEY, offerId.toString());
offer.tell(new OfferCommand.ApplyForOffer(applicantId, examScore, priorityIndex));
```

This keeps the chain-reaction cascade fully peer-to-peer between entities, with no central actor in the hot path and therefore no routing bottleneck.

> The system runs as a **single-node Pekko Cluster** (the node seeds itself). Sharding requires the cluster provider; horizontal scaling across nodes is possible later without changing the entity code, but is out of scope for this implementation.

### 4.3 Core Messages

> **Reliable delivery.** The two cascade messages below (`ApplyForOffer`, `RemoveFromRatings`)
> are **not** fire-and-forget `tell`s. In a multi-node deployment a lost cascade
> message would silently violate the placement invariant (e.g. an evicted applicant never learns
> they were displaced, and the freed seat is never refilled). They are therefore delivered through
> an **application-level durable outbox** built into each event-sourced entity: the send is persisted
> (`OutboxEnqueued`) atomically with the domain events that justify it, redelivered to the
> destination `EntityRef` until acknowledged, and **de-duplicated by a per-producer sequence
> watermark** on the consumer side (so duplicate delivery cannot corrupt state — this also closes the
> otherwise non-idempotent `ApplyForOffer`). This gives at-least-once delivery, durability across
> crash/partition, and exactly-once *processing*, while the HTTP request/response messages stay plain
> ask-pattern calls against the entity's normal command protocol. Pekko's
> `Sharding{Producer,Consumer}Controller` were evaluated and rejected (they would retype the sharded
> region to `SequencedMessage` and break the ask endpoints); see
> [DESIGN_DECISIONS.md ADR-004](DESIGN_DECISIONS.md#adr-004--reliable-delivery-for-cascade-messages).

#### `ApplyForOffer` — `ApplicantActor` → `OfferActor` (direct, via `EntityRef`)

Sent when an applicant wishes to compete for an offer. Carries the applicant's ID, their exam score, and the priority index of this offer in their list. No actor reference is carried — the offer resolves the applicant's `EntityRef` from `applicantId` if it later needs to reply.

#### `RemoveFromRatings` — `OfferActor` → `ApplicantActor` (direct, via `EntityRef`)

Sent when an applicant has been evicted from an offer's rated list due to a stronger competitor arriving. The `OfferActor` resolves the displaced applicant's `EntityRef` from its id and delivers this through its durable outbox (ADR-004). Upon receiving this, the `ApplicantActor` pops the current top priority from its queue and attempts the next one.

> **No cancellation message.** There is deliberately no applicant→offer "remove me" cascade. Voluntary
> cancellation of a held seat is **out of scope** in the current system: doing it correctly requires
> recalling a previously-evicted applicant into the freed seat (a waitlist + reverse cascade), which
> is a separate, heavier feature. Applicants can only **add** priorities; see §5.

### 4.4 Chain Reaction

The chain reaction is the self-sustaining cascade of displacements that keeps the allocation state consistent without any external coordination:

```
Applicant A is on Offer O1's rated list (priority 1).

A stronger applicant B applies to O1.
  → O1's rated list is full; A is the weakest entry.
  → O1 resolves A's EntityRef from A's id and sends RemoveFromRatings DIRECTLY.

A receives RemoveFromRatings.
  → A pops O1 from its priority queue.
  → A resolves O2's EntityRef and sends ApplyForOffer to O2 (now top priority).

O2 processes A's application.
  → If O2 has room: A is placed. Chain ends.
  → If O2 is full and A is the weakest: O2 displaces its weakest (C) directly.
    → C receives RemoveFromRatings and the chain continues from C.
```

This cascade propagates until every displaced applicant either finds a new offer with available capacity or exhausts their priority list.

### 4.5 Quiescence & the Campaign Coordinator

Because the cascade is asynchronous, a consistent snapshot of all rated lists (for archiving, §7)
is only meaningful when **no cascade message is in flight**. The system detects this **provably**,
not heuristically:

- A **cluster-singleton `CampaignCoordinator`** owns the campaign phase FSM:
  `ACTIVE → FREEZING → QUIESCENT → ARCHIVING → ACTIVE` (state persisted; survives singleton
  relocation).
- **Freeze:** in `FREEZING` the coordinator publishes a cluster-wide frozen flag; mutation routes
  return `423 Locked`, reads stay open. No *new* cascade can start.
- **Drain detection:** a **striped, reconcilable in-flight aggregate** following the Dijkstra–Scholten
  discipline — an outbox entry counts from the moment its `OutboxEnqueued` persists until its
  `OutboxAcked` persists. Each producer periodically **republishes its full outstanding set** (only
  while non-empty) to a versioned per-producer stripe; global in-flight = the sum of set sizes. The
  stripes are `STRIPE_COUNT=32` **sharded entities** (routed by `producerId % 32`); the coordinator
  reads the total at drain time by a **pull scatter-gather** across all stripes (an unavailable stripe
  reads as not-drained, never a silent zero). The stripe is a **rebuildable cache** over the durable
  outboxes, so lost/reordered updates and crashes self-heal. Because "in flight" is defined as *enqueued-but-unacked in the durable outbox*, a slow or
  partitioned link **cannot** produce a false zero. `QUIESCENT` is declared only when the sum stays `0`
  for **longer than one republish interval** after freeze (reconciliation is eventually-correct, so a
  zero that outlasts the interval is real). Cost scales with cascade volume, not actor count.
- **Failure mode:** if drain stalls (a node holding unconfirmed messages is unreachable), the
  coordinator times out and **aborts the archive with an explicit error** rather than snapshotting a
  non-quiescent system.

This mechanism is custom code that rides on the durable outbox lifecycle (§4.3); the framework
supplies the durable persists, not the global settled-signal. See
[DESIGN_DECISIONS.md ADR-005](DESIGN_DECISIONS.md#adr-005--quiescence-detection-via-a-reconcilable-striped-aggregate)
for the full comparison against the rejected alternatives (journal-offset probe, global counter
actor, in-memory counter).

---

## 5. Application Lifecycle

1. **Admin registers the applicant** — sets their username and exam score. The auth layer inserts a `users` row (username uniqueness enforced here) and returns the generated applicant id + activation token; the `ApplicantActor` is then initialized with only the exam score. The account exists but is inactive.
2. **Applicant activates their account** — sets their own password via username + activation token. Handled entirely by the auth service; the computational actor is not involved.
3. **Applicant adds an offer to their priority list** — each addition is immediately evaluated. If the applicant currently holds no position in any offer, `ApplyForOffer` is sent to the newly added offer automatically.
4. **Applicant is displaced by a competitor** (chain reaction) — handled entirely within the actor system; no user action required.
5. **Applicant exhausts their priority list** — they are unplaced; the system records this state. No further automatic action occurs until they add a new priority.

---

## 6. Web API

The API is implemented with **Pekko HTTP**. All request and response bodies are JSON. HTTP route handlers interact with the actor system via the **ask pattern**, bridging async actor communication into HTTP response futures.

### 6.1 Authentication & Authorization

**Mechanism:** JWT Bearer tokens. Tokens are issued on login and must be included in the `Authorization` header for all protected routes. Authentication is handled by a **DB-backed `AuthService`** (relational `users` table, §7) — **not** by the actor cluster. Login is by **username** + password. The issued JWT carries the applicant's UUID as subject and the role as a claim, so protected `/me` routes still resolve the caller's actor by id.

**Account activation:** When an admin creates an applicant, an activation token is generated and returned to the admin for out-of-band delivery. The applicant activates by **username + activation token + new password**, all verified by the auth service. An `ADMIN` account is seeded at startup from configuration.

| Role | Scope (role-gated actions) |
|---|---|
| `ADMIN` | Register applicants and offers; trigger and monitor ratings archives |
| `APPLICANT` | View own profile + placement (`/me`); manage own priority list |

> Offer listing and offer detail (with rated lists) are **public** (§6.4) and therefore not part of any
> role scope; both roles — and unauthenticated clients — can read them.

### 6.2 Admin Endpoints

All routes under `/admin` require the `ADMIN` role.

| Method | Path | Description |
|---|---|---|
| `POST` | `/admin/applicants` | Register a new applicant (auth row + actor init; returns applicant id + activation token) |
| `POST` | `/admin/offers` | Register a new offer (registry row + actor init); accepts metadata (`university`, `faculty`, `speciality`, `city`) and echoes it in the response |
| `POST` | `/admin/archive` | Trigger a ratings archive; freezes the campaign, waits for quiescence, snapshots all rated lists. Returns `202` + `{ archiveId }` |
| `GET` | `/admin/archive` | List all archive jobs (newest first); returns `[{ archiveId, status, archivedAt }]` (`status` is `IN_PROGRESS` / `COMPLETE` / `ABORTED`; `archivedAt` is null until the job completes) |
| `GET` | `/admin/archive/{archiveId}` | Archive header + **paginated index** of its offers (ids + names only, no ratings): `{ archiveId, completedAt, offerCount, offers: [{ offerId, name }], page, size, total }`. Query: `page`, `size` (≤100). `404` if unknown, `409` if the job is not `COMPLETE` |
| `GET` | `/admin/archive/{archiveId}/offers/{offerId}` | One archived offer's self-contained snapshot, enriched at archive time: `{ offerId, name, seatLimit, university, faculty, speciality, city, ratings: [{ rank, applicantId, username, examScore }] }`. `404` if the archive/offer is unknown, `409` if the job is not `COMPLETE` |

> **Offer reads are unified.** A single offer is fetched via `GET /offers/{id}` (§6.4), which returns
> metadata **and** the live rated list, so there is no separate admin get-offer endpoint. Offer
> listing is available via `GET /offers` (backed by the relational registry, §7) — Cluster Sharding
> still does not enumerate entities, so listing reads the registry, never the cluster.

> **No admin get-applicant endpoint.** There is deliberately no `GET /admin/applicants/{id}`: the system
> exposes no applicant *listing*, so a single applicant id is undiscoverable from a client and a
> get-by-id endpoint would be dead weight. Removed for frontend readiness (ADR-008).

### 6.3 Applicant Endpoints

All routes under `/me` require the `APPLICANT` role and operate on the authenticated user's own data.

| Method | Path | Description |
|---|---|---|
| `GET` | `/me` | View own profile (username, exam score) **and current placement status** — current offer, the priority list (each entry enriched with the offer's `offerName` + `seatLimit`, with the active placement flagged), and an `unplaced` flag. Never returns the activation token. |
| `POST` | `/me/priorities` | Append an offer to the priority list (triggers immediate evaluation if unplaced) |

> **`GET /me/priorities` removed.** It was a strict subset of `GET /me`, whose `priorities` array
> already returns each entry's offer id, name, seat limit, priority index, and active flag. The priority
> API is now POST-only (ADR-008).

### 6.4 Public / Shared Endpoints

| Method | Path | Auth | Description |
|---|---|---|---|
| `POST` | `/auth/login` | None | Authenticate by **username + password**, receive JWT (handled by the auth service) |
| `POST` | `/auth/activate` | None | Activate account by **username + activation token + password** (handled by the auth service) |
| `GET` | `/offers` | **None (public)** | List offers (metadata only) from the relational registry — no actor contact. Supports server-side filtering and pagination (below). |
| `GET` | `/offers/{id}` | **None (public)** | Offer metadata **plus** its current rated list: `{ id, name, seatLimit, university, faculty, speciality, city, ratings: [...] }` |

**`GET /offers` — filtering & pagination.** All query params are optional:

| Param | Default | Meaning |
|---|---|---|
| `university`, `faculty`, `speciality`, `city` | — | Case-insensitive partial match (`ILIKE`); combined with AND |
| `page` | `0` | Zero-based page index |
| `size` | `20` | Page size, clamped to `[1, 100]` |

The response is a paginated envelope (not a bare array):

```json
{ "items": [ { "id": "...", "name": "...", "seatLimit": 10,
              "university": "...", "faculty": "...", "speciality": "...", "city": "..." } ],
  "page": 0, "size": 20, "total": 137 }
```

`total` is the full count of offers matching the filter, independent of the current page. Filtering and
counting run as plain SQL against the relational registry — the cluster is never enumerated.

**`GET /offers/{id}` — rated list shape.** Each rated entry carries the applicant's competitive
**rank** (1-based, descending by exam score) and a human-readable **username**, resolved via a single
batched lookup (never per-row, never from the actor journal):

```json
{ "id": "...", "name": "...", "seatLimit": 3,
  "university": "...", "faculty": "...", "speciality": "...", "city": "...",
  "ratings": [ { "rank": 1, "applicantId": "...", "username": "olena_k", "examScore": 198.5 },
               { "rank": 2, "applicantId": "...", "username": "ivan_p",  "examScore": 191.0 } ] }
```

> **Login and activation are username-addressed.** Credentials live in the relational `users` table,
> so login uses a conventional username (not the applicant id). The standalone
> `GET /offers/{id}/ratings` is **removed** — the rated list is the primary content of an offer and is
> returned inline by `GET /offers/{id}`.

> **Mutations during a freeze.** While the campaign is `FREEZING` / `QUIESCENT` / `ARCHIVING` (§4.5),
> all mutation routes (`POST /me/priorities`, `POST /admin/applicants`, `POST /admin/offers`)
> return **`423 Locked`**; read routes remain available.

---

## 7. Persistence

The system uses **two complementary persistence models on a single PostgreSQL instance**:

1. **Event Sourcing** (Pekko Persistence) for the **computational** actor state — the authoritative
   source for priority queues and rated lists.
2. A conventional **relational layer** (plain JDBC over a dedicated HikariCP pool) for everything that
   is *not* computation: identity/auth, the offer registry, and ratings archives. This is what keeps
   the cluster lean (§4.1) and makes username login and offer listing possible.

The relational layer has its **own HikariCP pool** (`app-relational`), configured under `app.db` and
sized independently of the Pekko journal's Slick pool. Both pools target the same PostgreSQL instance
but never share connections: registration writes a `users` row through the relational pool while the
new `ApplicantActor` persists its `Initialize` event through the journal pool, so the two paths scale
in parallel instead of contending for one undersized pool. Pool sizing (`app.db.max-pool-size`,
`min-idle`, `connection-timeout`) and the journal's `maxConnections` are a shared budget — their sum
must stay under the server's `max_connections`. Defaults: relational `32` + journal `32` = `64`.

All relational writes use full durability (`synchronous_commit = on`). Relaxing it for the high-volume
applicant insert was considered and rejected: latency measurement showed registration is bounded by the
load generator, not by commit durability, so the trade-off bought nothing. See
[DESIGN_DECISIONS.md ADR-002](DESIGN_DECISIONS.md#adr-002--db-backed-auth-service-with-username-login).

### 7.1 Relational layer (identity, registry, archive)

| Table | Purpose |
|---|---|
| `users` | Identity & auth: `applicant_id` (PK), `username` (UNIQUE), `password_hash`, `role`, `activated`, `activation_token`. Source of truth for login/activation/authorization. |
| `offers` | Offer registry of **immutable** metadata: `id`, `name`, `seat_limit`, plus the descriptive fields `university`, `faculty`, `speciality`, `city`. Written at registration; enables `GET /offers` listing, filtering, and pagination without enumerating the cluster. The descriptive fields are **registry-only** — they are never part of the `OfferActor` journal (the actor keeps only `name`/`seat_limit`). |
| `rating_archives` | Point-in-time snapshots: `archive_id`, `offer_id`, `archived_at`, `ratings JSONB`. One row per offer per archive run. |

The **archive** (`POST /admin/archive`) is gated on quiescence (§4.5): the `ArchiveCoordinator`
iterates the `offers` registry, asks each `OfferActor` for its rated list, and stores it as **JSONB**
(serializing the list as a document is far cheaper than normalizing each entry into rows for
write-once / read-as-a-whole report data). See
[DESIGN_DECISIONS.md ADR-006](DESIGN_DECISIONS.md#adr-006--archive-ratings-as-jsonb-gated-on-quiescence).

### 7.2 Event-sourced computational state

**Why event sourcing:**
- Actor state is recovered by replaying the event log on restart — no SQL queries block actor initialization
- The event log is the authoritative source of truth; snapshots are taken periodically to bound recovery time
- Fits naturally with the actor model: each actor (Applicant, Offer) manages its own event stream independently

Each `ApplicantActor` and `OfferActor` is a **persistent actor** with its own journal. The persistence id is derived from the sharded entity as `PersistenceId.of(typeKey.name(), entityId)` (e.g. `Applicant|<uuid>`), so a passivated entity recovers its exact stream when sharding re-creates it. The `ApplicantActor` snapshots every 100 events; the `OfferActor` snapshots every 50 events.

The underlying journal backend (PostgreSQL via JDBC journal) is configured in `application.conf`.

---

## 8. Technology Stack

| Concern | Technology |
|---|---|
| Language | Java 21 |
| Build | Gradle |
| Actor framework | Apache Pekko (Typed Actors) |
| Entity lifecycle / routing | Apache Pekko Cluster Sharding (multi-node, single-region cluster) |
| Reliable cascade delivery | Application-level durable outbox on Pekko Persistence (Event Sourcing) + consumer-side sequence dedup |
| Quiescence coordination | Pekko Cluster Singleton (`CampaignCoordinator`) + striped, reconcilable in-flight aggregate (rebuildable from the outboxes) |
| HTTP layer | Apache Pekko HTTP |
| Persistence (computation) | Apache Pekko Persistence (Event Sourcing) |
| Persistence (identity/registry/archive) | PostgreSQL relational layer via plain JDBC + a dedicated HikariCP pool (`app.db`, separate from the journal pool; JSONB for archives) |
| Authentication | JWT (Bearer tokens) |
| Password security | BCrypt |
| Serialization | JSON (Jackson) |
| Logging | SLF4J + Logback |

---

## 9. Code Organization

The package layout mirrors the architecture: the **cluster is pure computation**, and everything
non-computational (HTTP, identity, the relational layer) sits in clearly separate top-level packages.
A newcomer can read the top-level packages as a map of the system.

```
org.example
│  Main.java                  process entrypoint
│  Bootstrap.java             root guardian Behavior<Void> — wiring only (DB, sharding,
│                             singleton, HTTP bind, admin seeding). NOT a domain actor.
│
├─ api/                       the HTTP edge (Pekko HTTP routes); ask-pattern into the cluster
│  └─ dto/                    request/response JSON bodies
│
├─ auth/                      identity & authentication — runs OFF the cluster
│                             (AuthService, JwtUtil, PasswordUtil, AuthDirectives)
│
├─ cluster/                   everything that runs INSIDE the Pekko cluster
│  ├─ entity/                 sharded, event-sourced entities = the pure computation
│  │                          (ApplicantActor, OfferActor)
│  ├─ coordination/           campaign lifecycle, archiving, drain detection
│  │                          (CampaignCoordinator singleton, ArchiveCoordinator worker,
│  │                           InFlightCounter)
│  └─ reliability/            durable cascade delivery — the outbox
│                             (CascadeOutbox, OutboxEntry, CascadeKind)
│
├─ protocol/                  actor message contracts (the "wire")
│  │  CborSerializable        serialization marker
│  ├─ command/                ask-pattern + cascade commands (ApplicantCommand, OfferCommand)
│  └─ event/                  persisted domain events (ApplicantEvent, OfferEvent)
│
├─ model/                     pure value objects, no behavior
│                             (Applicant, Offer, RatedEntry, PriorityEntry, User, Role)
│
└─ persistence/               the relational layer (plain JDBC)
                              (Database, UserRepository, OfferRegistryRepository,
                               RatingArchiveRepository)
```

> **What is and isn't an actor.** Only `cluster/entity` (`ApplicantActor`, `OfferActor`),
> `cluster/coordination` (`CampaignCoordinator`, `ArchiveCoordinator`, `InFlightCounter`), and the
> root `Bootstrap` behavior are Pekko behaviors. `CascadeOutbox`/`OutboxEntry`/`CascadeKind` are plain
> data that live *inside* an entity's persisted state, and `model`/`persistence`/`auth` are ordinary
> classes with no actor involved. `Bootstrap` is the system's root guardian — it only wires the graph
> at startup; no request flows through it.