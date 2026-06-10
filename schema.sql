-- schema.sql — full schema for a fresh `seat_allocation` Postgres database.
--
-- Apply once against a fresh DB before starting the app, e.g.:
--   psql "postgresql://user:password@localhost:5432/seat_allocation" -f schema.sql
-- or, with the docker-compose Postgres running:
--   docker exec -i postgres_db psql -U user -d seat_allocation < schema.sql
--
-- Contains two groups of tables:
--   1. pekko-persistence-jdbc (1.1.x) journal + snapshot store — the event-sourced
--      backing store for ApplicantActor / OfferActor. These are NOT created by the
--      application; pekko-persistence-jdbc expects them to already exist.
--   2. The application's relational layer (users, offers, archive jobs/results) —
--      previously created at startup by db/Migrations.java, now defined here.

-- =============================================================================
-- 1. pekko-persistence-jdbc journal + snapshot schema (PostgreSQL)
-- =============================================================================

CREATE TABLE IF NOT EXISTS event_journal (
    ordering            BIGSERIAL,
    persistence_id      VARCHAR(255)            NOT NULL,
    sequence_number     BIGINT                  NOT NULL,
    deleted             BOOLEAN      DEFAULT FALSE NOT NULL,
    writer              VARCHAR(255)            NOT NULL,
    write_timestamp     BIGINT,
    adapter_manifest    VARCHAR(255),
    event_ser_id        INTEGER                 NOT NULL,
    event_ser_manifest  VARCHAR(255)            NOT NULL,
    event_payload       BYTEA                   NOT NULL,
    meta_ser_id         INTEGER,
    meta_ser_manifest   VARCHAR(255),
    meta_payload        BYTEA,
    PRIMARY KEY (persistence_id, sequence_number)
);

CREATE UNIQUE INDEX IF NOT EXISTS event_journal_ordering_idx ON event_journal (ordering);

CREATE TABLE IF NOT EXISTS event_tag (
    event_id    BIGINT,
    tag         VARCHAR(256),
    PRIMARY KEY (event_id, tag),
    CONSTRAINT fk_event_journal
        FOREIGN KEY (event_id)
        REFERENCES event_journal (ordering)
        ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS snapshot (
    persistence_id          VARCHAR(255)    NOT NULL,
    sequence_number         BIGINT          NOT NULL,
    created                 BIGINT          NOT NULL,
    snapshot_ser_id         INTEGER         NOT NULL,
    snapshot_ser_manifest   VARCHAR(255)    NOT NULL,
    snapshot_payload        BYTEA           NOT NULL,
    meta_ser_id             INTEGER,
    meta_ser_manifest       VARCHAR(255),
    meta_payload            BYTEA,
    PRIMARY KEY (persistence_id, sequence_number)
);

-- =============================================================================
-- 2. Application relational layer
-- =============================================================================

CREATE TABLE IF NOT EXISTS users (
    applicant_id     UUID        PRIMARY KEY,
    username         TEXT        UNIQUE NOT NULL,
    password_hash    TEXT,
    role             TEXT        NOT NULL,
    activated        BOOLEAN     NOT NULL DEFAULT false,
    activation_token TEXT
);

CREATE TABLE IF NOT EXISTS offers (
    id         UUID        PRIMARY KEY,
    name       TEXT        NOT NULL,
    seat_limit INT         NOT NULL,
    -- edbo-style descriptive metadata for browsing/filtering (registry-only; NOT in the actor journal)
    university TEXT,
    faculty    TEXT,
    speciality TEXT,
    city       TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Optional: indexes supporting case-insensitive partial (ILIKE) filtering on GET /offers.
-- Cheap and only worth creating once the catalogue is large; uncomment if needed.
-- CREATE INDEX IF NOT EXISTS offers_university_lower_idx ON offers (lower(university));
-- CREATE INDEX IF NOT EXISTS offers_faculty_lower_idx    ON offers (lower(faculty));
-- CREATE INDEX IF NOT EXISTS offers_speciality_lower_idx ON offers (lower(speciality));
-- CREATE INDEX IF NOT EXISTS offers_city_lower_idx       ON offers (lower(city));

CREATE TABLE IF NOT EXISTS archive_jobs (
    archive_id   UUID        PRIMARY KEY,
    status       TEXT        NOT NULL,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    offer_count  INT
);

CREATE TABLE IF NOT EXISTS rating_archives (
    archive_id  UUID        NOT NULL,
    offer_id    UUID        NOT NULL,
    archived_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ratings     JSONB       NOT NULL,
    PRIMARY KEY (archive_id, offer_id)
);