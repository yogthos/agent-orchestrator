;; agent-orchestrator - a coordination bus for agents in different harnesses
;; Copyright (C) 2026 Dmitri Sotnikov
;; SPDX-License-Identifier: GPL-3.0-or-later

(ns orchestrator.test-runner
  (:require [clojure.test :as t]
            orchestrator.core-test))

(defn -main [& _]
  (let [{:keys [fail error]} (t/run-tests 'orchestrator.core-test)]
    (System/exit (if (zero? (+ fail error)) 0 1))))
