;; agent-orchestrator - a coordination bus for agents in different harnesses
;; Copyright (C) 2026 Dmitri Sotnikov
;; SPDX-License-Identifier: GPL-3.0-or-later

(ns orchestrator.core-test
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [orchestrator.claims :as claims]
            [orchestrator.db :as db]
            [orchestrator.log :as log]
            [orchestrator.main :as main]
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
    (is (= :review-failed (next-state :test :failed)))
    (is (= :repair (next-state :review :changes)))
    (is (= :test (next-state :repair :repaired)))
    (is (= :judge (next-state :review :approved)))
    (is (= :repair (next-state :review-failed :changes)))
    (is (not (:ok (wf/step team-spec :review-failed wf/empty-ledger :approved))))
    (is (= :verify (next-state :judge :pass)))
    (is (= :repair (next-state :judge :fail)))
    (is (= :end (next-state :verify :passed)))
    (is (= :repair (next-state :verify :failed)))
    (is (seq (wf/validate (assoc-in team-spec [:states :solve :sees] [:nowhere])))))
  (is (not (re-find #"change nothing|unnecessary"
                    (get-in team-spec [:states :repair :prompt])))
      "repair must act on judge failures too, not skip when the review passed"))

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

(defn- team-setup []
  (let [c (db/open! ":memory:")
        roles [:planner :ideator-a :ideator-b :solver :tester :reviewer :repairer :judge]
        bindings (into {} (for [r roles] [r (str "agent-" (name r))]))]
    (doseq [id (vals bindings)] (log/join! c {:id id}))
    (let [w (wf/start! c (log/agent-row c (bindings :planner))
                       {:spec "team-solve" :goal "solve X" :bindings bindings})]
      {:c c :bindings bindings :id (:id w) :w w})))

(defn- yield-as!
  "Yield as whoever plays the current state's role."
  [{:keys [c bindings id]} verdict body]
  (let [w (wf/get-workflow c id)
        role (get-in team-spec [:states (:state w) :role])
        agent (log/agent-row c (bindings role))]
    (wf/yield! c agent {:workflow id :verdict verdict :body body})))

(defn- turn-for [c agent-id]
  (last (filter #(= "turn" (:kind %)) (log/inbox c (log/agent-row c agent-id) 500))))

(deftest team-solve-handoffs-are-filtered
  (let [{:keys [c bindings w] :as team} (team-setup)]
    (is (= "active" (:status w)))
    (is (= (bindings :planner) (:turn_of w)))
    (yield-as! team "planned" "PLAN-BODY")
    (yield-as! team "proposed" "A-PROPOSAL")
    (let [b-turn (turn-for c (bindings :ideator-b))]
      (is (re-find #"PLAN-BODY" (:body b-turn)) "ideator B still sees the plan")
      (is (not (re-find #"A-PROPOSAL" (:body b-turn))) "but not ideator A's proposal"))
    (yield-as! team "proposed" "B-PROPOSAL")
    (let [s-turn (turn-for c (bindings :solver))]
      (is (re-find #"PLAN-BODY" (:body s-turn)))
      (is (re-find #"A-PROPOSAL" (:body s-turn)))
      (is (re-find #"B-PROPOSAL" (:body s-turn))))
    (yield-as! team "solved" "SOLVER-WORK")
    (let [t-turn (turn-for c (bindings :tester))]
      (is (re-find #"PLAN-BODY" (:body t-turn)))
      (is (not (re-find #"A-PROPOSAL" (:body t-turn)))))
    (yield-as! team "passed" "CHECK-OUTPUT")
    (yield-as! team "approved" "REVIEWER-REASONING")
    (let [j-turn (turn-for c (bindings :judge))]
      (is (re-find #"SOLVER-WORK" (:body j-turn)))
      (is (re-find #"CHECK-OUTPUT" (:body j-turn)))
      (is (not (re-find #"REVIEWER-REASONING" (:body j-turn)))
          "the judge gets no reviewer reasoning")
      (is (not (re-find #"call `history`" (:body j-turn)))))))

(deftest team-solve-failed-check-and-verify-keep-work-open
  (let [{:keys [c bindings id] :as team} (team-setup)]
    (yield-as! team "planned" "PLAN-BODY")
    (yield-as! team "proposed" "A-PROPOSAL")
    (yield-as! team "proposed" "B-PROPOSAL")
    (yield-as! team "solved" "SOLVER-WORK")
    (let [w (yield-as! team "failed" "CHECK-FAILED")]
      (is (= "review-failed" (:state w)))
      (is (= (bindings :reviewer) (:turn_of w)))
      (is (= ["changes"] (:verdicts w))))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"accepts changes"
                          (yield-as! team "approved" "SHOULD-NOT-APPROVE")))
    (let [w (yield-as! team "changes" "FIX-IT")]
      (is (= "repair" (:state w)))
      (is (= (bindings :repairer) (:turn_of w))))
    (let [r-turn (turn-for c (bindings :repairer))]
      (is (re-find #"FIX-IT" (:body r-turn)))
      (is (not (re-find #"change nothing" (:body r-turn)))))
    (yield-as! team "repaired" "REPAIRED")
    (yield-as! team "passed" "CHECK-PASSED")
    (yield-as! team "approved" "LOOKS-GOOD")
    (let [w (yield-as! team "fail" "JUDGE-FINDINGS")]
      (is (= "repair" (:state w)))
      (is (= (bindings :repairer) (:turn_of w))))
    (let [r-turn (turn-for c (bindings :repairer))]
      (is (re-find #"JUDGE-FINDINGS" (:body r-turn)))
      (is (not (re-find #"change nothing" (:body r-turn)))))
    (yield-as! team "repaired" "REPAIRED-2")
    (yield-as! team "passed" "CHECK-PASSED-2")
    (yield-as! team "approved" "LOOKS-GOOD-2")
    (yield-as! team "pass" "JUDGE-PASS")
    (let [w (wf/get-workflow c id)]
      (is (= :verify (:state w)))
      (is (= (bindings :tester) (:turn_of (wf/summary w)))))
    (let [w (yield-as! team "failed" "FINAL-CHECK-FAILED")]
      (is (= "repair" (:state w)))
      (is (= "active" (:status w)))
      (is (not= "done" (:status w))))
    (yield-as! team "repaired" "REPAIRED-3")
    (yield-as! team "passed" "CHECK-PASSED-3")
    (yield-as! team "approved" "LOOKS-GOOD-3")
    (yield-as! team "pass" "JUDGE-PASS-3")
    (let [w (yield-as! team "passed" "FINAL-CHECK-PASSED")]
      (is (= "done" (:status w))))))

(deftest team-solve-needs-a-separate-agent-per-role
  (let [c (db/open! ":memory:")
        a (log/join! c {:id "a"})]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"separate agent per role"
                          (wf/start! c a {:spec "team-solve" :goal "g"
                                          :bindings {"planner" "a" "ideator-a" "a"}})))
    (let [w (wf/start! c a {:spec "team-solve" :goal "g" :role "planner"})]
      (is (= "forming" (:status w)))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"separate agent per role"
                            (wf/join! c a {:workflow (:id w) :role "solver"}))))))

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

(deftest claude-hooks-follow-runtime-join
  (let [root (io/file (System/getProperty "java.io.tmpdir")
                      (str "ao-hook-test-" (System/nanoTime)))
        joined (json/write-str {:session_id "session-holon"
                                :hook_event_name "PostToolUse"
                                :tool_name "mcp__plugin_agent-orchestrator_bus__join"
                                :tool_input {:agent "claude-holon" :role "implementer"}})
        stop (json/write-str {:session_id "session-holon"
                              :hook_event_name "Stop"
                              :stop_hook_active false})
        other-stop (json/write-str {:session_id "session-architect"
                                    :hook_event_name "Stop"
                                    :stop_hook_active false})
        role-only-join (json/write-str {:session_id "session-holon"
                                        :hook_event_name "PostToolUse"
                                        :tool_name "mcp__plugin_agent-orchestrator_bus__join"
                                        :tool_input {:role "reviewer"}})]
    (try
      (is (= "claude-holon" (main/hook-agent root joined "claude-arch" true))
          "a successful join records the new id for this session")
      (is (= "claude-holon" (main/hook-agent root stop "claude-arch" false))
          "later hooks use the joined id")
      (is (= "claude-arch" (main/hook-agent root other-stop "claude-arch" false))
          "another session keeps its configured id")
      (is (= "claude-holon" (main/hook-agent root role-only-join "claude-arch" true))
          "a role-only join does not reset the session id")
      (finally
        (doseq [f (reverse (file-seq root))] (.delete f))))))

(deftest agy-hooks-follow-runtime-join
  (let [root (io/file (System/getProperty "java.io.tmpdir")
                      (str "ao-agy-hook-test-" (System/nanoTime)))
        joined (json/write-str {:conversationId "conv-123"
                                :hookEventName "PostToolUse"
                                :toolCall {:name "call_mcp_tool"
                                           :args {:ServerName "bus"
                                                  :ToolName "join"
                                                  :Arguments {:agent "agy-planner" :role "planner"}}}})
        failed-join (json/write-str {:conversationId "conv-123"
                                     :hookEventName "PostToolUse"
                                     :error "tool failed"
                                     :toolCall {:name "call_mcp_tool"
                                                :args {:ServerName "bus"
                                                       :ToolName "join"
                                                       :Arguments {:agent "agy-broken"}}}})
        other-tool (json/write-str {:conversationId "conv-other"
                                    :hookEventName "PostToolUse"
                                    :toolCall {:name "call_mcp_tool"
                                               :args {:ServerName "jolt-lsp"
                                                      :ToolName "join"
                                                      :Arguments {:agent "wrong-server"}}}})
        stop (json/write-str {:conversationId "conv-123"
                              :hookEventName "Stop"
                              :terminationReason "NO_TOOL_CALL"
                              :fullyIdle true
                              :continuationActive false})
        direct-join (json/write-str {:conversationId "conv-direct"
                                     :hookEventName "PostToolUse"
                                     :toolCall {:name "mcp__bus__join"
                                                :args {:agent "agy-reviewer"}}})]
    (try
      (is (= "agy-planner" (main/hook-agent root joined "agy-arch" true))
          "a successful call_mcp_tool join records the new id for this conversation")
      (is (= "agy-planner" (main/hook-agent root failed-join "agy-arch" true))
          "a failed join does not overwrite the recorded id")
      (is (= "agy-planner" (main/hook-agent root stop "agy-arch" false))
          "later hooks use the joined id")
      (is (= "agy-arch" (main/hook-agent root other-tool "agy-arch" true))
          "unrelated MCP servers do not alter the recorded agent")
      (is (= "agy-reviewer" (main/hook-agent root direct-join "agy-arch" true))
          "direct bus join tool calls are also recorded")
      (finally
        (doseq [f (reverse (file-seq root))] (.delete f))))))

(deftest agy-stop-and-session-start-hooks
  (let [[c a b] (fresh)]
    (log/append! c {:channel "general" :kind "turn" :from "arch" :to "impl" :body "next turn"})
    (let [res (json/read-str (main/stop-decision c b {:terminationReason "NO_TOOL_CALL"
                                                      :fullyIdle true
                                                      :continuationActive false}
                                                 "agy")
                             :key-fn keyword)]
      (is (= "continue" (:decision res)))
      (is (re-find #"unacknowledged event" (:reason res))))
    (is (nil? (main/stop-decision c b {:terminationReason "NO_TOOL_CALL"
                                       :fullyIdle true
                                       :continuationActive true}
                                  "agy"))
        "does not loop when continuationActive is true")
    (is (nil? (main/stop-decision c b {:terminationReason "NO_TOOL_CALL"
                                       :fullyIdle false
                                       :continuationActive false}
                                  "agy"))
        "defers while background tasks are running")
    (is (nil? (main/stop-decision c b {:terminationReason "USER_CANCELED"
                                       :fullyIdle true
                                       :continuationActive false}
                                  "agy"))
        "does not force continue after user cancel")
    (is (= "{}" (main/agy-session-start nil)))
    (let [start (json/read-str (main/agy-session-start "hello bus") :key-fn keyword)]
      (is (= "hello bus" (get-in start [:injectSteps 0 :systemMessage :systemMessage]))))))

(deftest stop-hook-blocks-actionable-events-when-idle
  (let [[c a b] (fresh)]
    (log/append! c {:channel "general" :kind "turn" :from "arch" :to "impl" :body "next turn"})
    (is (= "block" (-> (main/stop-decision c b {:stop_hook_active false :background_tasks []})
                       (json/read-str :key-fn keyword) :decision)))))

(deftest stop-hook-defers-to-background-work
  (let [[c a b] (fresh)]
    (log/append! c {:channel "general" :kind "turn" :from "arch" :to "impl" :body "next turn"})
    (is (nil? (main/stop-decision c b {:stop_hook_active false
                                       :background_tasks [{:id "task-1" :type "subagent" :status "running"
                                                           :description "implement the turn" :agent_type "coder"}]}))
        "a running subagent will wake the session itself")
    (log/append! c {:channel "general" :kind "message" :from "arch" :to "impl" :body "reply"})
    (is (nil? (main/stop-decision c b {:stop_hook_active false
                                       :background_tasks [{:id "task-2" :type "shell" :status "running"
                                                           :description "measure" :command "jolt test"}]}))
        "direct mail also waits for in-flight background work")))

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
