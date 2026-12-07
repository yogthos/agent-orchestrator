;; agent-orchestrator - a coordination bus for agents in different harnesses
;; Copyright (C) 2026 Dmitri Sotnikov
;; SPDX-License-Identifier: GPL-3.0-or-later

(ns orchestrator.watch
  "Waiting for events addressed to an agent, without the agent polling.

  Two sources of 'look again': this process's own writes (orchestrator.bus)
  and other processes' commits, which SQLite reports through PRAGMA
  data_version. A waiter wakes on either, re-reads the log past its mark, and
  otherwise sleeps. The check is one PRAGMA every `tick-ms`."
  (:require [orchestrator.bus :as bus]
            [orchestrator.db :as db]
            [orchestrator.log :as log]))

(def tick-ms 250)

(defn await-events
  "Block until events visible to `agent-id` with id > `after` exist, or
  `timeout-ms` passes (nil: forever). Returns the events (maybe empty).
  `stop?` is checked each tick so a caller can abandon the wait."
  ([conn agent-id after timeout-ms] (await-events conn agent-id after timeout-ms (constantly false)))
  ([conn agent-id after timeout-ms stop?]
   (let [deadline (when timeout-ms (+ (System/currentTimeMillis) timeout-ms))]
     (loop [version nil]
       (let [v (db/data-version conn)
             found (when (not= v version)
                     (when-let [agent (log/agent-row conn agent-id)]
                       (seq (log/visible-since conn agent after))))]
         (cond
           found (vec found)
           (stop?) []
           (and deadline (>= (System/currentTimeMillis) deadline)) []
           :else
           ;; Our own writes signal the bus; a commit elsewhere moves
           ;; data_version, which the next pass sees. Either way, look again.
           (if (bus/await-signal tick-ms) (recur nil) (recur v))))))))

(defn describe
  "One event as a few lines of text for a notification or a hook."
  [{:keys [id kind from subject body workflow broadcast to_role]}]
  (let [body (str body)
        body (if (> (count body) 4000) (str (subs body 0 4000) "… (truncated; see thread " id ")") body)]
    (str "#" id " " kind " from " (or from "?")
         (cond broadcast " (broadcast)" to_role (str " (to @" to_role ")") :else "")
         (when workflow (str " [workflow " workflow "]"))
         (when subject (str ": " subject))
         (when-not (= "" body) (str "\n" body)))))
