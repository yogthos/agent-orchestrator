;; agent-orchestrator - a coordination bus for agents in different harnesses
;; Copyright (C) 2026 Dmitri Sotnikov
;; SPDX-License-Identifier: GPL-3.0-or-later

(ns orchestrator.claims
  "Leased advisory locks on named resources (a file, a module, 'the build'),
  scoped to the claimant's channel. First writer wins, decided by the row as
  in samizdat.store.tasks/claim!; re-claiming what you hold renews the lease;
  an expired lease is free. Every change is also appended to the log so the
  history shows who held what.

  Convention: name files by their path relative to the repository root
  (`src/app/core.clj`), so agents in the same project agree on the name."
  (:require [orchestrator.db :as db]
            [orchestrator.log :as log]))

(def max-ttl-s (* 24 3600))

(defn active
  "Live claims in `channel`, optionally only `agent-id`'s."
  ([conn channel]
   (db/fetch conn ["SELECT * FROM claims WHERE channel = ? AND expires_at > ? ORDER BY resource"
                   channel (db/now)]))
  ([conn channel agent-id]
   (db/fetch conn ["SELECT * FROM claims WHERE channel = ? AND holder = ? AND expires_at > ?
                    ORDER BY resource" channel (str agent-id) (db/now)])))

(defn claim!
  "Take or renew `resource` for `agent` (an agents row) for `ttl-s` seconds.
  Returns {:claimed true :claim row} or {:claimed false :held_by row}."
  [conn agent resource ttl-s note]
  (let [ttl (long (min max-ttl-s (max 1 (or ttl-s 900))))
        channel (:channel agent)
        now (db/now)
        result
        (db/atomic
         conn
         (fn []
           (db/execute! conn ["DELETE FROM claims WHERE channel = ? AND resource = ? AND expires_at <= ?"
                              channel resource now])
           (db/execute! conn ["INSERT INTO claims (channel, resource, holder, note, expires_at, created_at)
                               VALUES (?, ?, ?, ?, ?, ?)
                               ON CONFLICT(channel, resource) DO UPDATE SET
                                 expires_at = excluded.expires_at,
                                 note = COALESCE(excluded.note, claims.note)
                               WHERE claims.holder = excluded.holder"
                              channel resource (:id agent) note (db/plus-seconds ttl) now])
           (let [row (db/fetch-one conn ["SELECT * FROM claims WHERE channel = ? AND resource = ?"
                                         channel resource])]
             (if (= (:id agent) (:holder row))
               {:claimed true :claim row}
               {:claimed false :held_by row}))))]
    (when (:claimed result)
      (log/append! conn {:channel channel :kind "claim" :from (:id agent)
                         :subject resource :body note
                         :data {:resource resource :expires_at (get-in result [:claim :expires_at])}}))
    result))

(defn release!
  "Let go of `resource` if `agent` holds it. Returns true when released."
  [conn agent resource]
  (let [released (db/atomic conn
                            (fn []
                              (db/execute! conn ["DELETE FROM claims WHERE channel = ? AND resource = ? AND holder = ?"
                                                 (:channel agent) resource (:id agent)])
                              (pos? (db/change-count conn))))]
    (when released
      (log/append! conn {:channel (:channel agent) :kind "release" :from (:id agent)
                         :subject resource :data {:resource resource}}))
    released))
