;; agent-orchestrator - a coordination bus for agents in different harnesses
;; Copyright (C) 2026 Dmitri Sotnikov
;; SPDX-License-Identifier: GPL-3.0-or-later

(ns orchestrator.search
  "BM25 full-text search over the log. Adapted from samizdat.store.logsearch:
  events_fts is filled lazily, so the write path pays nothing and a search
  first indexes every event past the highest rowid the index holds."
  (:require [clojure.string :as str]
            [orchestrator.db :as db]
            [orchestrator.log :as log]))

(def ^:private batch 500)

(defn fts-query
  "Free text as an FTS5 OR query of quoted terms. FTS5 treats several
  characters as operators, so raw prose is not a safe query string."
  [text]
  (->> (str/split (str/lower-case (or text "")) #"[^\p{L}\p{N}]+")
       (remove #(< (count %) 2))
       distinct
       (take 12)
       (map #(str "\"" % "\""))
       (str/join " OR ")))

(defn- doc [{:keys [subject body from_agent kind data]}]
  (str/join " " (remove str/blank? [kind from_agent subject body data])))

(defn catch-up!
  "Index every event past the highest rowid events_fts holds; returns how many."
  [conn]
  (db/with-conn
    (loop [n 0]
      (let [from (or (:m (db/fetch-one conn ["SELECT max(rowid) AS m FROM events_fts"])) 0)
            rows (db/fetch conn ["SELECT id, kind, from_agent, subject, body, data
                                  FROM events WHERE id > ? ORDER BY id LIMIT ?" from batch])]
        (if (empty? rows)
          n
          (do (db/atomic conn
                         #(doseq [r rows]
                            (db/execute! conn ["INSERT INTO events_fts (rowid, body) VALUES (?, ?)"
                                               (:id r) (doc r)])))
              (recur (+ n (count rows)))))))))

(defn search
  "Events matching `query`, best first, each with a :snippet. Optional
  channel / kind / from filters. Empty when the query has no usable term."
  [conn {:keys [query channel kind from limit] :or {limit 10}}]
  (let [q (fts-query query)]
    (if (str/blank? q)
      []
      (do (catch-up! conn)
          (let [conds (cond-> []
                        channel (conj ["e.channel = ?" channel])
                        kind (conj ["e.kind = ?" kind])
                        from (conj ["e.from_agent = ?" from]))]
            (mapv (fn [row] (assoc (log/shape row) :snippet (:snippet row)))
                  (db/fetch conn
                            (into [(str "SELECT e.*, snippet(events_fts, 0, '[', ']', '…', 16) AS snippet
                                         FROM events_fts f JOIN events e ON e.id = f.rowid
                                         WHERE events_fts MATCH ?"
                                        (apply str (map #(str " AND " (first %)) conds))
                                        " ORDER BY bm25(events_fts) LIMIT ?")]
                                  (concat [q] (map second conds) [(long (min 100 (max 1 limit)))])))))))))
