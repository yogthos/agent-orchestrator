;; agent-orchestrator - a coordination bus for agents in different harnesses
;; Copyright (C) 2026 Dmitri Sotnikov
;; SPDX-License-Identifier: GPL-3.0-or-later

(ns orchestrator.core-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [orchestrator.claims :as claims]
            [orchestrator.db :as db]
            [orchestrator.log :as log]
            [orchestrator.mcp :as mcp]
            [orchestrator.search :as search]
            [orchestrator.tasks :as tasks]
            [orchestrator.watch :as watch]
            [orchestrator.workflow :as wf]))

(defn- fresh []
  (let [c (db/open! ":memory:")]
    [c (log/join! c {:id "arch" :role "architect"})
     (log/join! c {:id "impl" :role "implementer"})
     (log/join! c {:id "other" :channel "elsewhere"})]))

(deftest visibility-and-cursors
  (let [[c a b o] (fresh)]
    (log/append! c {:channel "general" :kind "message" :from "arch" :to "impl" :body "direct"})
    (log/append! c {:channel "general" :kind "message" :from "arch" :body "broadcast"})
    (log/append! c {:channel "general" :kind "message" :from "arch" :to-role "implementer" :body "to role"})
    (log/append! c {:channel "general" :kind "verdict" :from "arch" :body "quiet record"})
    (testing "direct, role and broadcast mail arrive; quiet kinds and own mail don't"
      (is (= ["direct" "broadcast" "to role"] (map :body (log/inbox c b))))
      (is (empty? (log/inbox c a))))
    (testing "other channels don't see broadcasts"
      (is (empty? (log/inbox c o))))
    (testing "reading doesn't acknowledge; ack moves the cursor and never back"
      (is (= 3 (count (log/inbox c b))))
      (log/ack! c "impl" 2)
      (is (= ["to role"] (map :body (log/inbox c b))))
      (log/ack! c "impl" 1)
      (is (= 2 (log/cursor c "impl"))))
    (testing "the quiet record is still in history"
      (is (= "quiet record" (:body (last (log/history c {:kind "verdict"}))))))))

(deftest refuses-a-newer-database
  (let [[c] (fresh)]
    (db/execute! c "PRAGMA user_version = 999")
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"schema v999" (db/migrate! c)))))

(deftest threads-and-idempotency
  (let [[c] (fresh)
        m1 (log/append! c {:channel "general" :kind "message" :from "arch" :to "impl" :body "q"})
        m2 (log/append! c {:channel "general" :kind "message" :from "impl" :to "arch" :body "a"
                           :reply-to (:id m1) :request-id "r1"})
        m3 (log/append! c {:channel "general" :kind "message" :from "impl" :to "arch" :body "a"
                           :reply-to (:id m1) :request-id "r1"})]
    (is (= [(:id m1) (:id m2)] (map :id (log/thread c (:id m2)))))
    (is (:duplicate m3))
    (is (= (:id m2) (:id m3)))))

(deftest search-finds-text
  (let [[c] (fresh)]
    (log/append! c {:channel "general" :kind "message" :from "arch" :to "impl" :body "the parser is broken"})
    (log/append! c {:channel "general" :kind "message" :from "arch" :to "impl" :body "unrelated"})
    (is (= ["the parser is broken"] (map :body (search/search c {:query "Parser!"}))))
    (is (= [] (search/search c {:query "?"})))))

(deftest claims-are-exclusive-and-leased
  (let [[c a b] (fresh)]
    (is (:claimed (claims/claim! c a "src/x.clj" 60 "editing")))
    (is (not (:claimed (claims/claim! c b "src/x.clj" 60 nil))))
    (is (:claimed (claims/claim! c a "src/x.clj" 60 nil)) "renewal")
    (is (not (claims/release! c b "src/x.clj")))
    (is (claims/release! c a "src/x.clj"))
    (is (:claimed (claims/claim! c b "src/x.clj" 60 nil)))
    (testing "claims are per channel"
      (let [o (log/agent-row c "other")]
        (is (:claimed (claims/claim! c o "src/x.clj" 60 nil)))
        (is (= ["other"] (map :holder (claims/active c "elsewhere"))))))
    (testing "an expired lease is free"
      (db/execute! c ["UPDATE claims SET expires_at = '2000-01-01T00:00:00.000Z'"])
      (is (:claimed (claims/claim! c a "src/x.clj" 60 nil))))))

(deftest tasks-notify-assignee
  (let [[c a b] (fresh)
        t (tasks/create! c a {:title "write tests" :assignee "impl"})]
    (is (= "task" (:kind (last (log/inbox c b)))))
    (is (thrown? clojure.lang.ExceptionInfo (tasks/update! c a (:id t) {:status "in_progress"})))
    (is (= "in_progress" (:status (tasks/update! c b (:id t) {:status "in_progress"}))))
    (is (= "review" (:status (tasks/update! c b (:id t) {:status "review"}))))
    (testing "the assignee's own updates go to the creator, not the channel"
      (is (= ["arch"] (distinct (map :to (filter #(= "task" (:kind %)) (log/inbox c a)))))))
    (testing "a self-assigned task wakes nobody"
      (let [n (count (log/inbox c b))]
        (tasks/create! c a {:title "mine" :assignee "arch"})
        (is (= n (count (log/inbox c b))))))))

(def spec (wf/load-spec "spec-review"))

(deftest step-is-pure-and-gated
  (testing "the :on table"
    (is (= :implement (:to (wf/step spec :spec wf/empty-ledger :ready))))
    (is (not (:ok (wf/step spec :spec wf/empty-ledger :approved)))))
  (testing "four `changes` in a row from review halts"
    (let [run (reduce (fn [{:keys [ledger]} [state v]] (wf/step spec state ledger v))
                      {:ledger wf/empty-ledger}
                      (concat [[:spec :ready]]
                              (apply concat (repeat 4 [[:implement :submitted] [:review :changes]]))))]
      (is (= :halt (:to run)))
      (is (:gate run))))
  (testing "approval resets the streak"
    (let [run (reduce (fn [{:keys [ledger]} [state v]] (wf/step spec state ledger v))
                      {:ledger wf/empty-ledger}
                      [[:review :changes] [:review :changes] [:review :changes] [:review :approved]
                       [:review :changes]])]
      (is (= :implement (:to run))))))

(deftest specs-validate
  (is (empty? (wf/validate spec)))
  (is (seq (wf/validate (assoc-in spec [:states :spec :on :ready] :nowhere)))))

(def team-spec (wf/load-spec "team-solve"))

(deftest team-solve-has-memdoor-roles-and-sequence
  (is (empty? (wf/validate team-spec)))
  (is (= #{:planner :ideator-a :ideator-b :solver :tester :reviewer :repairer :judge}
         (set (keys (:roles team-spec)))))
  (let [next-state (fn [state verdict]
                     (:to (wf/step team-spec state wf/empty-ledger verdict)))]
    (is (= :ideate-a (next-state :plan :planned)))
    (is (= :ideate-b (next-state :ideate-a :proposed)))
    (is (= :solve (next-state :ideate-b :proposed)))
    (is (= :test (next-state :solve :solved)))
    (is (= :review (next-state :test :passed)))
    (is (= :review (next-state :test :failed)))
    (is (= :repair (next-state :review :changes)))
    (is (= :test (next-state :repair :repaired)))
    (is (= :judge (next-state :review :approved)))
    (is (= :end (next-state :judge :pass)))
    (is (= :repair (next-state :judge :fail)))))

(deftest team-solve-gates-loop-boundaries
  (testing "four `changes` in a row from review halt"
    (let [run (reduce (fn [{:keys [ledger]} [state v]]
                        (wf/step team-spec state ledger v))
                      {:ledger wf/empty-ledger}
                      [[:review :changes] [:repair :repaired] [:test :passed]
                       [:review :changes] [:repair :repaired] [:test :passed]
                       [:review :changes] [:repair :repaired] [:test :passed]
                       [:review :changes]])]
      (is (= :halt (:to run)))
      (is (:gate run))))
  (testing "two judge failures in a row halt"
    (let [cycle [[:judge :fail] [:repair :repaired] [:test :passed] [:review :approved]]
          run (loop [steps (concat cycle cycle) ledger wf/empty-ledger result nil]
                (if (or (empty? steps) (= :halt (:to result)))
                  result
                  (let [[state v] (first steps)
                        r (wf/step team-spec state ledger v)]
                    (recur (rest steps) (:ledger r) r))))]
      (is (= :halt (:to run)))
      (is (:gate run))))
  (testing "the step budget halts"
    (is (= :halt (:to (wf/step team-spec :plan (assoc wf/empty-ledger :steps 59) :planned))))))

(deftest forming-workflow-waits-for-all-roles
  (let [c (db/open! ":memory:")
        a (log/join! c {:id "a"})
        b (log/join! c {:id "b"})
        w (wf/start! c a {:spec "spec-review" :goal "ship it" :role "architect"})
        id (:id w)]
    (is (= "forming" (:status w)))
    (is (= "a" (get-in w [:bindings :architect])))
    (is (= ["implementer"] (:missing_roles w)))
    (is (contains? (:roles w) "implementer"))
    (is (nil? (:turn_of w)))
    (is (empty? (log/inbox c a)) "no turn is announced until every role has joined")
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"unknown role"
                          (wf/join! c b {:workflow id :role "nope"})))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"already"
                          (wf/join! c b {:workflow id :role "architect"})))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"forming"
                          (wf/yield! c a {:workflow id :verdict "ready"})))
    (let [w2 (wf/join! c b {:workflow id :role "implementer"})
          turn (last (log/inbox c a))]
      (is (= "active" (:status w2)))
      (is (= "a" (:turn_of w2)))
      (is (= "architect" (:role w2)))
      (is (= "turn" (:kind turn)) "the first role is woken once the last role joins")
      (is (re-find #"spec-review" (:body turn)))
      (is (= "active" (:status (wf/join! c b {:workflow id :role "implementer"})))
          "rejoining the same role is idempotent"))))

(deftest workflow-join-tool
  (let [c (db/open! ":memory:")
        _ (log/join! c {:id "a"})
        _ (log/join! c {:id "b"})
        ctxa (mcp/context c "a" (fn [_]))
        ctxb (mcp/context c "b" (fn [_]))
        start (-> (mcp/call-tool ctxa "workflow_start" {:spec "spec-review" :goal "g" :role "architect"})
                  :content first :text (json/read-str :key-fn keyword) :workflow)
        id (:id start)
        join (-> (mcp/call-tool ctxb "workflow_join" {:workflow id :role "implementer"})
                 :content first :text (json/read-str :key-fn keyword) :workflow)]
    (is (= "forming" (:status start)))
    (is (= "active" (:status join)))
    (is (= "a" (:turn_of join)))
    (is (:isError (mcp/call-tool ctxb "workflow_join" {:workflow id :role "architect"})))))

(deftest self-handoff-turn-is-visible
  (let [c (db/open! ":memory:")
        a (log/join! c {:id "a"})
        w (wf/start! c a {:spec "spec-review" :goal "g"
                          :bindings {"architect" "a" "implementer" "a"}})
        id (:id w)]
    (is (= "active" (:status w)))
    (is (= "turn" (:kind (last (log/inbox c a)))))
    (log/ack! c "a" (log/max-id c))
    (wf/yield! c a {:workflow id :verdict "ready" :body "SPEC"})
    (let [turn (last (log/inbox c a))]
      (is (= "turn" (:kind turn)))
      (is (= "implement" (:state (:data turn)))))))

(deftest workflow-control-rebind-completes-forming
  (let [c (db/open! ":memory:")
        a (log/join! c {:id "a"})
        b (log/join! c {:id "b"})
        w (wf/start! c a {:spec "spec-review" :goal "g" :role "architect"})
        w2 (wf/control! c a {:workflow (:id w) :action "rebind"
                             :bindings {"implementer" "b"}})]
    (is (= "active" (:status w2)))
    (is (= "a" (:turn_of w2)))
    (is (= "turn" (:kind (last (log/inbox c a)))))))

(deftest spec-review-round-trip
  (let [[c a b] (fresh)
        w (wf/start! c a {:spec "spec-review" :goal "ship it"})
        id (:id w)]
    (is (= "arch" (:turn_of w)))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"not yours"
                          (wf/yield! c b {:workflow id :verdict "submitted"})))
    (claims/claim! c a "README.md" 600 "rewriting")
    (wf/yield! c a {:workflow id :verdict "ready" :body "SPEC"})
    (let [turn (last (log/inbox c b))]
      (is (= "turn" (:kind turn)))
      (is (re-find #"SPEC" (:body turn)))
      (is (re-find #"README.md \(arch: rewriting" (:body turn)) "other agents' claims are listed"))
    (is (= "arch" (:turn_of (wf/yield! c b {:workflow id :verdict "submitted" :body "done"}))))
    (is (= "done" (:status (wf/yield! c a {:workflow id :verdict "done"}))))
    (is (= "workflow" (:kind (last (log/inbox c b)))) "the end is announced")))

(deftest watcher-wakes-on-write
  (let [[c a b] (fresh)
        waiter (future (watch/await-events c "impl" 0 5000))]
    (Thread/sleep 100)
    (log/append! c {:channel "general" :kind "message" :from "arch" :to "impl" :body "ping"})
    (is (= ["ping"] (map :body (deref waiter 2000 :timeout))))))

(deftest turns-lead-the-inbox
  (let [[c a b] (fresh)
        ctx (mcp/context c "impl" (fn [_]))]
    (log/append! c {:channel "general" :kind "message" :from "arch" :to "impl" :body "fyi"})
    (wf/start! c a {:spec "spec-review" :goal "g" })
    (wf/yield! c a {:workflow (:id (first (wf/list-workflows c {}))) :verdict "ready" :body "SPEC"})
    (let [{:keys [events hint]} (-> (mcp/call-tool ctx "inbox" {}) :content first :text
                                    (json/read-str :key-fn keyword))]
      (is (= ["turn" "message"] (map :kind events)))
      (is (re-find (re-pattern (str (reduce max (map :id events)))) hint)))))

(deftest mcp-tool-errors-are-errors
  (let [[c] (fresh)
        ctx (mcp/context c "arch" (fn [_]))]
    (is (:isError (mcp/call-tool ctx "send" {:to "nobody" :body "x"})))
    (is (:isError (mcp/call-tool ctx "nope" {})))
    (let [ok (mcp/call-tool ctx "send" {:to "impl" :body "x"})]
      (is (not (:isError ok)))
      (is (= "impl" (-> ok :content first :text (json/read-str :key-fn keyword) :sent first :to))))))
