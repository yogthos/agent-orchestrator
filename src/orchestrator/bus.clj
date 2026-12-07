;; agent-orchestrator - a coordination bus for agents in different harnesses
;; Copyright (C) 2026 Dmitri Sotnikov
;; SPDX-License-Identifier: GPL-3.0-or-later

(ns orchestrator.bus
  "In-process wake-ups. Adapted from samizdat.events, reduced to the one
  thing a waiter needs: 'something was written, look again'.

  The log is the source of truth and a waiter always re-reads it past its
  cursor, so the bus carries no events, only a signal. Writes from OTHER
  processes don't come through here; `orchestrator.watch` notices those via
  SQLite's data_version.")

(defonce ^:private signal (atom (promise)))

(defn publish!
  "Wake everyone currently waiting. Never blocks."
  []
  (let [[old _] (swap-vals! signal (fn [_] (promise)))]
    (deliver old true))
  nil)

(defn await-signal
  "Block until the next publish! or `ms` elapses. Returns true when signalled."
  [ms]
  (boolean (deref @signal (long ms) false)))
