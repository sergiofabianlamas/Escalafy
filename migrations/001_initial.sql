-- ============================================================
-- Migration 001: Initial schema
-- Escalafy Analytics Pipeline
-- ============================================================

-- ------------------------------------------------------------
-- events
-- Central table. Every raw event from every store lands here.
--
-- idempotency_key: SHA-256 hash of (store_id + session_id +
-- timestamp + event_type + event_object_id). Prevents duplicate
-- writes when clients retry or the network duplicates a request.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS events (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    store_id          TEXT NOT NULL,
    event_type        TEXT NOT NULL,
    session_id        TEXT NOT NULL,
    event_timestamp   TEXT NOT NULL,
    user_ip           TEXT NOT NULL,
    event_object_id   TEXT NOT NULL,
    idempotency_key   TEXT NOT NULL UNIQUE,
    created_at        TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Fast lookups by store + date (used by reporting and aggregation)
CREATE INDEX IF NOT EXISTS idx_events_store_date
    ON events (store_id, event_timestamp);

-- Fast lookups by session (used by identity and journey endpoint)
CREATE INDEX IF NOT EXISTS idx_events_session
    ON events (session_id);

-- Fast lookups by checkout_id (used by journey endpoint)
CREATE INDEX IF NOT EXISTS idx_events_checkout
    ON events (event_object_id)
    WHERE event_type IN ('checkout_start', 'checkout_success');


-- ------------------------------------------------------------
-- users
-- One row per resolved user identity, keyed by (store_id, primary_ip).
-- Built and maintained by the identity worker.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS users (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    store_id      TEXT NOT NULL,
    primary_ip    TEXT NOT NULL,
    first_seen    TEXT NOT NULL,
    last_seen     TEXT NOT NULL,
    created_at    TEXT NOT NULL DEFAULT (datetime('now')),

    UNIQUE (store_id, primary_ip)
);

CREATE INDEX IF NOT EXISTS idx_users_store
    ON users (store_id);


-- ------------------------------------------------------------
-- session_user_links
-- Maps each session_id to a resolved user_id.
-- Built by the identity worker. Used by reporting for unique_users.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS session_user_links (
    session_id  TEXT NOT NULL,
    user_id     INTEGER NOT NULL,
    store_id    TEXT NOT NULL,

    PRIMARY KEY (session_id, store_id),
    FOREIGN KEY (user_id) REFERENCES users(id)
);

CREATE INDEX IF NOT EXISTS idx_sul_user
    ON session_user_links (user_id);


-- ------------------------------------------------------------
-- daily_aggregates
-- Pre-computed funnel counts per (store_id, date).
-- Populated by the aggregation worker every 60 seconds.
-- The reporting API reads from here — never from raw events.
-- This is what makes the report endpoint fast at scale.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS daily_aggregates (
    store_id              TEXT NOT NULL,
    report_date           TEXT NOT NULL,  -- ISO date: YYYY-MM-DD
    unique_users          INTEGER NOT NULL DEFAULT 0,
    sessions              INTEGER NOT NULL DEFAULT 0,
    page_views            INTEGER NOT NULL DEFAULT 0,
    add_to_carts          INTEGER NOT NULL DEFAULT 0,
    checkouts_started     INTEGER NOT NULL DEFAULT 0,
    checkouts_completed   INTEGER NOT NULL DEFAULT 0,
    updated_at            TEXT NOT NULL DEFAULT (datetime('now')),

    PRIMARY KEY (store_id, report_date)
);
