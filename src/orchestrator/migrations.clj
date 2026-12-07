;; agent-orchestrator - a coordination bus for agents in different harnesses
;; Copyright (C) 2026 Dmitri Sotnikov
;; SPDX-License-Identifier: GPL-3.0-or-later

(ns orchestrator.migrations
  "The schema, as a vector of migrations. Entry i takes the database from
  user_version i to i+1. Append only: never edit a migration that shipped.")

(def migrations
  [;; v1
   [;; Who is on the bus. `channel` scopes broadcasts; `role` is what
    ;; workflows and @role addressing bind to.
    "CREATE TABLE agents (
       id          TEXT PRIMARY KEY,
       channel     TEXT NOT NULL DEFAULT 'general',
       role        TEXT,
       harness     TEXT,
       description TEXT,
       joined_at   TEXT NOT NULL,
       last_seen   TEXT NOT NULL)"

    ;; The log. Every message, turn handoff, verdict, task change and claim is
    ;; a row here, and nothing is ever updated or deleted. to_agent and
    ;; to_role both NULL means broadcast to the channel.
    "CREATE TABLE events (
       id          INTEGER PRIMARY KEY AUTOINCREMENT,
       channel     TEXT NOT NULL,
       kind        TEXT NOT NULL,
       from_agent  TEXT,
       to_agent    TEXT,
       to_role     TEXT,
       thread_id   INTEGER,
       reply_to    INTEGER,
       subject     TEXT,
       body        TEXT,
       data        TEXT,
       workflow_id TEXT,
       request_id  TEXT,
       created_at  TEXT NOT NULL)"
    "CREATE INDEX idx_events_channel ON events(channel, id)"
    "CREATE INDEX idx_events_to ON events(to_agent, id)"
    "CREATE INDEX idx_events_thread ON events(thread_id, id)"
    "CREATE INDEX idx_events_workflow ON events(workflow_id, id)"
    ;; Idempotent sends: a retried call with the same request_id is a no-op.
    "CREATE UNIQUE INDEX idx_events_request ON events(from_agent, request_id)
       WHERE request_id IS NOT NULL"

    ;; Full-text index over the log, filled lazily (see orchestrator.search).
    "CREATE VIRTUAL TABLE events_fts USING fts5(body, tokenize = 'porter unicode61')"

    ;; Read position per agent. Reading never changes state; only `ack` moves
    ;; this. Replaces samizdat's per-message read_at, which broke broadcasts.
    "CREATE TABLE cursors (
       agent      TEXT PRIMARY KEY,
       last_id    INTEGER NOT NULL DEFAULT 0,
       updated_at TEXT NOT NULL)"

    ;; Leased advisory locks. A lease past expires_at is free to take.
    "CREATE TABLE claims (
       resource   TEXT PRIMARY KEY,
       holder     TEXT NOT NULL,
       note       TEXT,
       expires_at TEXT NOT NULL,
       created_at TEXT NOT NULL)"

    "CREATE TABLE tasks (
       id          INTEGER PRIMARY KEY AUTOINCREMENT,
       channel     TEXT NOT NULL,
       title       TEXT NOT NULL,
       body        TEXT,
       status      TEXT NOT NULL DEFAULT 'open',
       assignee    TEXT,
       created_by  TEXT,
       parent_id   INTEGER,
       workflow_id TEXT,
       created_at  TEXT NOT NULL,
       updated_at  TEXT NOT NULL)"
    "CREATE INDEX idx_tasks_status ON tasks(channel, status)"

    ;; A running workflow: which spec, where it is, who plays which role.
    ;; ledger is JSON the gates read (steps, verdict streaks).
    "CREATE TABLE workflows (
       id         TEXT PRIMARY KEY,
       channel    TEXT NOT NULL,
       spec       TEXT NOT NULL,
       goal       TEXT,
       state      TEXT NOT NULL,
       status     TEXT NOT NULL DEFAULT 'active',
       bindings   TEXT NOT NULL,
       ledger     TEXT NOT NULL,
       created_by TEXT,
       created_at TEXT NOT NULL,
       updated_at TEXT NOT NULL)"]

   ;; v2: claims are scoped to a channel. With one database shared by every
   ;; project, `src/core.clj` claimed in one project blocked the same path in
   ;; another.
   ["CREATE TABLE claims_v2 (
       channel    TEXT NOT NULL,
       resource   TEXT NOT NULL,
       holder     TEXT NOT NULL,
       note       TEXT,
       expires_at TEXT NOT NULL,
       created_at TEXT NOT NULL,
       PRIMARY KEY (channel, resource))"
    "INSERT INTO claims_v2 (channel, resource, holder, note, expires_at, created_at)
       SELECT COALESCE(a.channel, 'general'), c.resource, c.holder, c.note, c.expires_at, c.created_at
       FROM claims c LEFT JOIN agents a ON a.id = c.holder"
    "DROP TABLE claims"
    "ALTER TABLE claims_v2 RENAME TO claims"]])
