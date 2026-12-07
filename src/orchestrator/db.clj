;; agent-orchestrator - a coordination bus for agents in different harnesses
;; Copyright (C) 2026 Dmitri Sotnikov
;; SPDX-License-Identifier: GPL-3.0-or-later

(ns orchestrator.db
  "Connection, serialized access and the migration runner, over SQLite
  (jolt-lang/db's jdbc.core over libsqlite3). Adapted from samizdat.store.db.

  Every harness spawns its own stdio server, and they all share one database
  file. WAL keeps readers and the writer from excluding each other, and
  busy_timeout covers two processes writing at once. Inside one process all
  access goes through one lock: concurrent FFI calls into one sqlite handle
  are not proven safe under Chez threads."
  (:require [clojure.string :as str]
            [db.jdbc]
            [jdbc.core :as jdbc]
            [orchestrator.bus :as bus]
            [orchestrator.migrations :as migrations]))

(def conn-lock (Object.))

(defmacro with-conn
  "Serialize all access to the connection, reads included."
  [& body]
  `(locking conn-lock ~@body))

(defn connect
  "Open `path` (a file, or \":memory:\") with WAL and a busy timeout."
  [path]
  (let [conn (jdbc/connection (str "sqlite:" path))]
    (jdbc/execute! conn "PRAGMA journal_mode = WAL")
    (jdbc/execute! conn "PRAGMA busy_timeout = 5000")
    conn))

(defn fetch [conn q] (with-conn (jdbc/fetch conn q)))

(defn fetch-one [conn q] (with-conn (jdbc/fetch-one conn q)))

(defn execute! [conn q] (with-conn (jdbc/execute! conn q)))

(def ^:dynamic *in-tx* false)

(defn atomic
  "Run f inside one immediate transaction, rolling back on failure. The lock
  is held throughout, so nothing else in this process interleaves. Nested
  calls join the outer transaction. After the outermost commit, waiters in
  this process are signalled (orchestrator.bus)."
  [conn f]
  (if *in-tx*
    (f)
    (let [value (with-conn
                  (jdbc/execute! conn "BEGIN IMMEDIATE")
                  (try
                    (let [value (binding [*in-tx* true] (f))]
                      (jdbc/execute! conn "COMMIT")
                      value)
                    (catch Throwable e
                      (try (jdbc/execute! conn "ROLLBACK") (catch Throwable _ nil))
                      (throw e))))]
      (bus/publish!)
      value)))

(defn last-insert-id [conn]
  (with-conn (:id (jdbc/fetch-one conn "select last_insert_rowid() as id"))))

(defn change-count
  "Rows affected by the statement just executed on this connection. Call it
  inside the same `atomic` or `with-conn` as the statement."
  [conn]
  (with-conn (-> (jdbc/fetch-one conn "SELECT changes() AS n") :n)))

(defn data-version
  "SQLite's PRAGMA data_version: changes whenever ANOTHER connection commits.
  The cheap cross-process 'something happened' signal."
  [conn]
  (with-conn (:data_version (jdbc/fetch-one conn "PRAGMA data_version"))))

(defn iso-millis
  "`s`, an ISO-8601 instant, with exactly three fraction digits, so TEXT
  columns sort chronologically. Instant.toString drops a zero fraction."
  [s]
  (let [s (str s)]
    (if-let [[_ base frac] (re-find #"^(.*?)(?:\.(\d+))?Z$" s)]
      (str base "." (subs (str (or frac "") "000") 0 3) "Z")
      s)))

(defn now [] (iso-millis (java.time.Instant/now)))

(defn plus-seconds
  "The ISO timestamp `secs` from now, at the same width as `now`."
  [secs]
  (iso-millis (.plusMillis (java.time.Instant/now) (long (* 1000 secs)))))

(defn close [conn]
  (when-let [f (:close conn)] (f)))

(defn schema-version [conn]
  (or (-> (jdbc/fetch-one conn "PRAGMA user_version") vals first) 0))

(defn migrate!
  "Apply every migration past the current user_version, each in its own
  transaction with the version bump inside it. Returns the version in effect."
  [conn]
  (with-conn
    (let [applied (schema-version conn)
          total (count migrations/migrations)]
      ;; An older binary on a newer database would run queries against tables
      ;; it doesn't know the shape of, and fail later with a confusing SQL
      ;; error (an opencode service kept a stale server running). Refuse.
      (when (> applied total)
        (throw (ex-info (str "the database is at schema v" applied " but this agent-orchestrator"
                             " only knows v" total "; update the binary (and restart whatever"
                             " runs it, e.g. `opencode service restart`)")
                        {:code "schema_too_new" :applied applied :known total})))
      (doseq [[i statements] (map-indexed vector (subvec migrations/migrations (min applied total)))]
        (let [version (+ applied i 1)]
          (jdbc/execute! conn "BEGIN IMMEDIATE")
          (try
            ;; A second process may have migrated between our read and our lock.
            (when (< (schema-version conn) version)
              (doseq [sql statements]
                (try
                  (jdbc/execute! conn sql)
                  (catch Throwable e
                    (throw (ex-info (str "Migration v" version " failed: " (ex-message e))
                                    {:version version
                                     :statement (subs sql 0 (min 120 (count sql)))}
                                    e)))))
              ;; PRAGMA takes no bound parameters; version is an index, never input.
              (jdbc/execute! conn (str "PRAGMA user_version = " (long version))))
            (jdbc/execute! conn "COMMIT")
            (catch Throwable e
              (try (jdbc/execute! conn "ROLLBACK") (catch Throwable _ nil))
              (throw e)))))
      (schema-version conn))))

(defn open!
  "Connect, migrate, return the connection. Creates the parent directory."
  [path]
  (when-not (= ":memory:" (str path))
    (some-> (java.io.File. (str path)) .getAbsoluteFile .getParentFile .mkdirs))
  (doto (connect path) (migrate!)))

(defn in-clause
  "\"(?,?,?)\" for `n` parameters."
  [n]
  (str "(" (str/join "," (repeat n "?")) ")"))
