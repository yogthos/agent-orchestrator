;; agent-orchestrator - a coordination bus for agents in different harnesses
;; Copyright (C) 2026 Dmitri Sotnikov
;; SPDX-License-Identifier: GPL-3.0-or-later

(ns orchestrator.log
  "The shared, append-only event log, and each agent's read position in it.
  Adapted from samizdat.store.journal (emit!/events-since) and
  samizdat.store.messages (send!/inbox), merged: a message is just an event
  with an addressee.

  Visibility: an agent sees an event when it is addressed to that agent, to
  its role in its channel, or broadcast to its channel, and it didn't send
  it. Reading never changes state; `ack!` moves the cursor."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [orchestrator.db :as db]))

;; --- agents -------------------------------------------------------------------

(def ^:private id-pattern #"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")

(defn valid-id? [s] (boolean (and (string? s) (re-matches id-pattern s))))

(defn agent-row [conn id]
  (db/fetch-one conn ["SELECT * FROM agents WHERE id = ?" (str id)]))

(defn join!
  "Register `id`, or refresh it. Fields given as nil keep their old value."
  [conn {:keys [id channel role harness description]}]
  (when-not (valid-id? id)
    (throw (ex-info "agent ids are 1-64 chars of letters, digits, '.', '_' or '-'"
                    {:code "bad_agent_id" :id id})))
  (let [now (db/now)]
    (db/atomic conn
               (fn []
                 (if (agent-row conn id)
                   (db/execute! conn ["UPDATE agents SET
                                         channel = COALESCE(?, channel),
                                         role = COALESCE(?, role),
                                         harness = COALESCE(?, harness),
                                         description = COALESCE(?, description),
                                         last_seen = ?
                                       WHERE id = ?"
                                      channel role harness description now id])
                   (db/execute! conn ["INSERT INTO agents
                                         (id, channel, role, harness, description, joined_at, last_seen)
                                       VALUES (?, ?, ?, ?, ?, ?, ?)"
                                      id (or channel "general") role harness description now now]))
                 (db/execute! conn ["INSERT OR IGNORE INTO cursors (agent, last_id, updated_at)
                                     VALUES (?, 0, ?)" id now])))
    (agent-row conn id)))

(defn touch! [conn id]
  (db/execute! conn ["UPDATE agents SET last_seen = ? WHERE id = ?" (db/now) (str id)]))

(defn roster
  ([conn] (db/fetch conn ["SELECT * FROM agents ORDER BY channel, id"]))
  ([conn channel] (db/fetch conn ["SELECT * FROM agents WHERE channel = ? ORDER BY id" channel])))

(defn agents-with-role [conn channel role]
  (db/fetch conn ["SELECT * FROM agents WHERE channel = ? AND role = ? ORDER BY last_seen DESC"
                  channel (str role)]))

;; --- appending ------------------------------------------------------------------

(defn- ->json [x] (when (some? x) (json/write-str x :escape-slash false)))

(defn- <-json [s]
  (when-not (str/blank? s)
    (try (json/read-str s :key-fn keyword) (catch Throwable _ s))))

(defn shape
  "A row as agents see it."
  [{:keys [id channel kind from_agent to_agent to_role thread_id reply_to
           subject body data workflow_id created_at]}]
  (cond-> {:id id :kind kind :channel channel :from from_agent :at created_at}
    to_agent (assoc :to to_agent)
    to_role (assoc :to_role to_role)
    (and (nil? to_agent) (nil? to_role)) (assoc :broadcast true)
    (and thread_id (not= thread_id id)) (assoc :thread thread_id)
    reply_to (assoc :reply_to reply_to)
    subject (assoc :subject subject)
    body (assoc :body body)
    data (assoc :data (<-json data))
    workflow_id (assoc :workflow workflow_id)))

(defn event [conn id]
  (some-> (db/fetch-one conn ["SELECT * FROM events WHERE id = ?" (long id)]) shape))

(defn append!
  "Append one event and return it (shaped). `reply-to` makes it part of that
  event's thread; otherwise `thread` names one, or it starts its own. A
  repeated `request-id` from the same sender returns the original event
  instead of appending a second."
  [conn {:keys [channel kind from to to-role thread reply-to subject body data
                workflow request-id]}]
  (when (str/blank? (str channel)) (throw (ex-info "an event needs a channel" {:code "bad_request"})))
  (when (str/blank? (str kind)) (throw (ex-info "an event needs a kind" {:code "bad_request"})))
  (db/atomic
         conn
         (fn []
           (if-let [dup (and request-id from
                             (db/fetch-one conn ["SELECT * FROM events WHERE from_agent = ? AND request_id = ?"
                                                 from request-id]))]
             (assoc (shape dup) :duplicate true)
             (let [parent (when reply-to
                            (or (db/fetch-one conn ["SELECT id, thread_id FROM events WHERE id = ?" (long reply-to)])
                                (throw (ex-info (str "no event " reply-to " to reply to")
                                                {:code "not_found"}))))
                   thread-id (or (some-> parent :thread_id) (some-> parent :id) (some-> thread long))]
               (db/execute! conn ["INSERT INTO events
                                     (channel, kind, from_agent, to_agent, to_role, thread_id, reply_to,
                                      subject, body, data, workflow_id, request_id, created_at)
                                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                                  (str channel) (name kind) from to (some-> to-role name) thread-id
                                  (some-> reply-to long) subject body (->json data) workflow
                                  request-id (db/now)])
               (let [id (db/last-insert-id conn)]
                 (when-not thread-id
                   (db/execute! conn ["UPDATE events SET thread_id = id WHERE id = ?" id]))
                 (event conn id)))))))

;; --- reading --------------------------------------------------------------------

(def quiet-kinds
  "Kinds that are record, not mail: broadcast ones stay in history and out of
  inboxes (and so never wake anyone). Addressed directly, they still arrive."
  ["note" "verdict" "claim" "release" "workflow" "task"])

(defn- visible-clause
  "SQL and params for 'events this agent should see', not counting its own
  mail. A workflow `turn` is a server handoff and is visible even when the
  same agent plays both roles."
  [{:keys [id channel role]}]
  [(str "(from_agent IS NOT ? OR kind = 'turn') AND (to_agent = ?"
        " OR (to_agent IS NULL AND channel = ? AND (to_role IS NULL OR to_role = ?)"
        " AND kind NOT IN " (db/in-clause (count quiet-kinds)) "))")
   (into [id id channel (or role "")] quiet-kinds)])

(defn cursor [conn agent-id]
  (or (:last_id (db/fetch-one conn ["SELECT last_id FROM cursors WHERE agent = ?" (str agent-id)])) 0))

(defn max-id [conn]
  (or (:m (db/fetch-one conn ["SELECT max(id) AS m FROM events"])) 0))

(defn visible-since
  "Events visible to `agent` (an agents row) with id > `after`, oldest first."
  ([conn agent after] (visible-since conn agent after 100))
  ([conn agent after limit]
   (let [[clause params] (visible-clause agent)]
     (mapv shape
           (db/fetch conn (into [(str "SELECT * FROM events WHERE id > ? AND " clause
                                      " ORDER BY id LIMIT ?")]
                                (concat [(long after)] params [(long limit)])))))))

(defn inbox
  "Unacknowledged events for `agent`: visible ones past its cursor."
  ([conn agent] (inbox conn agent 100))
  ([conn agent limit] (visible-since conn agent (cursor conn (:id agent)) limit)))

(defn ack!
  "Move `agent-id`'s cursor to `up-to` (never backwards). Returns the cursor."
  [conn agent-id up-to]
  (db/execute! conn ["UPDATE cursors SET last_id = MAX(last_id, ?), updated_at = ? WHERE agent = ?"
                     (long up-to) (db/now) (str agent-id)])
  (cursor conn agent-id))

(defn thread
  "Every event in the thread `id` belongs to, oldest first."
  [conn id]
  (when-let [row (db/fetch-one conn ["SELECT thread_id FROM events WHERE id = ?" (long id)])]
    (mapv shape (db/fetch conn ["SELECT * FROM events WHERE thread_id = ? ORDER BY id"
                                (:thread_id row)]))))

(defn history
  "The shared log, filtered. Newest `limit` matching, returned oldest first.
  Filters: channel, kind (string or list), from, to (an agent: addressed to it
  directly), thread, workflow, after (id), before (id)."
  [conn {:keys [channel kind from to thread workflow after before limit]
         :or {limit 50}}]
  (let [kinds (cond (nil? kind) nil (string? kind) [kind] :else (vec kind))
        conds (cond-> []
                channel (conj ["channel = ?" [channel]])
                (seq kinds) (conj [(str "kind IN " (db/in-clause (count kinds))) kinds])
                from (conj ["from_agent = ?" [from]])
                to (conj ["to_agent = ?" [to]])
                thread (conj ["thread_id = ?" [(long thread)]])
                workflow (conj ["workflow_id = ?" [workflow]])
                after (conj ["id > ?" [(long after)]])
                before (conj ["id < ?" [(long before)]]))
        where (if (seq conds) (str " WHERE " (str/join " AND " (map first conds))) "")]
    (->> (db/fetch conn (into [(str "SELECT * FROM events" where " ORDER BY id DESC LIMIT ?")]
                              (concat (mapcat second conds) [(long (min 500 (max 1 limit)))])))
         reverse
         (mapv shape))))
