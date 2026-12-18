;; agent-orchestrator - a coordination bus for agents in different harnesses
;; Copyright (C) 2026 Dmitri Sotnikov
;; SPDX-License-Identifier: GPL-3.0-or-later

(ns orchestrator.workflow
  "Gated turn-taking between agents, as data.

  A spec (resources/workflows/*.edn) names roles, states and, per state, the
  role that acts there and the verdicts it may yield. The pure `step` takes a
  workflow and a verdict and decides where it goes next: gates first (in
  order, first match wins, as in samizdat's team-solve `decide`), then the
  state's :on table. `yield!` wraps it: it appends the verdict to the log,
  moves the workflow, and appends a `turn` event addressed to whoever plays
  the next role, which is what wakes them."
  (:require [clojure.data.json :as json]
            [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [orchestrator.claims :as claims]
            [orchestrator.db :as db]
            [orchestrator.log :as log]))

;; --- specs ------------------------------------------------------------------------

(def terminal #{:end :halt})

(defn validate
  "Problems with `spec`, as strings; empty when it is well formed."
  [{:keys [name roles start states gates]}]
  (let [state-ids (set (keys states))
        target-ok? #(or (terminal %) (state-ids %))]
    (vec
     (concat
      (when (str/blank? (str name)) ["spec needs a :name"])
      (when-not (map? roles) ["spec needs a :roles map"])
      (when-not (state-ids start) [(str ":start " start " is not a state")])
      (for [[sid {:keys [role on sees]}] states
            problem (concat
                     (when-not (contains? roles role) [(str "state " sid " has unknown role " role)])
                     (when (empty? on) [(str "state " sid " has no :on verdicts")])
                     (for [[v target] on :when (not (target-ok? target))]
                       (str "state " sid " verdict " v " goes to unknown state " target))
                     (for [seen (or sees []) :when (not (state-ids seen))]
                       (str "state " sid " sees unknown state " seen)))]
        problem)
      (for [{:keys [go in]} gates
            problem (concat (when-not (target-ok? go) [(str "gate goes to unknown state " go)])
                            (when (and in (not (state-ids in))) [(str "gate :in unknown state " in)]))]
        problem)))))

(defn- user-dir []
  (io/file (or (System/getenv "AO_HOME")
               (str (System/getProperty "user.home") "/.agent-orchestrator"))
           "workflows"))

(def builtin ["spec-review" "team-solve"])

(defn load-spec
  "The spec named `spec-name`: ~/.agent-orchestrator/workflows/<name>.edn wins
  over the built-in resource of the same name."
  [spec-name]
  (when-not (re-matches #"[A-Za-z0-9._-]+" (str spec-name))
    (throw (ex-info (str "bad workflow name " (pr-str spec-name)) {:code "bad_request"})))
  (let [f (io/file (user-dir) (str spec-name ".edn"))
        text (cond (.exists f) (slurp f)
                   :else (some-> (io/resource (str "workflows/" spec-name ".edn")) slurp))
        spec (or (some-> text edn/read-string)
                 (throw (ex-info (str "no workflow spec named " spec-name) {:code "not_found"})))
        problems (validate spec)]
    (when (seq problems)
      (throw (ex-info (str "workflow " spec-name " is invalid: " (str/join "; " problems))
                      {:code "bad_spec" :problems problems})))
    spec))

(defn available
  "Names of the specs that can be started."
  []
  (let [dir (user-dir)
        user (when (.isDirectory dir)
               (for [f (.listFiles dir) :let [n (.getName f)] :when (str/ends-with? n ".edn")]
                 (subs n 0 (- (count n) 4))))]
    (vec (sort (distinct (concat builtin user))))))

;; --- the pure part ------------------------------------------------------------

(def empty-ledger {:steps 0 :runs {} :history []})

(defn- gate-matches? [{:keys [in verdict streak steps]} {:keys [state verdict-given run-length total]}]
  (and (or (nil? in) (= in state))
       (or (nil? verdict) (= verdict verdict-given))
       (or (nil? streak) (>= run-length streak))
       (or (nil? steps) (>= total steps))))

(defn step
  "Where `verdict` (a keyword) moves a workflow in `state` with `ledger`.
  Returns {:ok true :to state-or-terminal :ledger ledger' :why reason} or
  {:ok false :error message} when the verdict isn't one the state accepts."
  [spec state ledger verdict]
  (let [{:keys [on]} (get-in spec [:states state])]
    (if-not (contains? on verdict)
      {:ok false
       :error (str "state " (name state) " accepts " (str/join ", " (map name (keys on)))
                   "; got " (name verdict))}
      (let [{prev :verdict n :n} (get-in ledger [:runs state])
            run-length (if (= prev verdict) (inc n) 1)
            total (inc (:steps ledger))
            facts {:state state :verdict-given verdict :run-length run-length :total total}
            gate (first (filter #(gate-matches? % facts) (:gates spec)))
            to (if gate (:go gate) (get on verdict))]
        {:ok true
         :to to
         :gate (some-> gate :why)
         :ledger (-> ledger
                     (assoc :steps total)
                     (assoc-in [:runs state] {:verdict verdict :n run-length})
                     (update :history #(vec (take-last 30 (conj % [state verdict to])))))}))))

;; --- persistence --------------------------------------------------------------------

(defn- kw-ledger
  "The ledger back from JSON: keyword states and verdicts."
  [m]
  (-> m
      (update :runs (fn [runs] (into {} (for [[k {:keys [verdict n]}] runs]
                                          [(keyword (name k)) {:verdict (keyword verdict) :n n}]))))
      (update :history (fn [h] (mapv #(mapv keyword %) h)))))

(defn- row->wf [row]
  (when row
    (-> row
        (update :state keyword)
        (update :bindings #(json/read-str % :key-fn keyword))
        (update :ledger #(kw-ledger (json/read-str % :key-fn keyword))))))

(defn get-workflow [conn id]
  (row->wf (db/fetch-one conn ["SELECT * FROM workflows WHERE id = ?" (str id)])))

(defn list-workflows [conn {:keys [channel status]}]
  (mapv row->wf
        (db/fetch conn (into [(str "SELECT * FROM workflows WHERE 1 = 1"
                                   (when channel " AND channel = ?")
                                   (when status " AND status = ?")
                                   " ORDER BY created_at DESC LIMIT 50")]
                             (remove nil? [channel status])))))

(defn- new-id [spec-name]
  (str spec-name "-" (subs (str/replace (str (random-uuid)) "-" "") 0 6)))

(defn summary
  "What an agent is told about a workflow. A forming workflow names the roles
  still missing and describes every role so the starter can hand them out."
  [{:keys [id spec goal state status bindings ledger]}]
  (let [s (try (load-spec spec) (catch Throwable _ nil))
        st (get-in s [:states state])
        missing (when (and s (= "forming" status))
                  (vec (sort (map name (remove #(contains? bindings %) (keys (:roles s)))))))]
    (cond-> {:id id :spec spec :goal goal :state (name state) :status status
             :bindings bindings :steps (:steps ledger)}
      (and st (= "active" status))
      (assoc :turn_of (get bindings (:role st))
             :role (name (:role st))
             :verdicts (mapv name (keys (:on st))))
      (= "forming" status)
      (assoc :missing_roles missing
             :roles (into {} (for [[k v] (:roles s)] [(name k) v]))))))

(defn- claims-note
  "Live claims held by agents other than `agent` in the channel, as a line
  per claim, or nil. Claims are advisory and invisible unless looked for, so
  the turn, the moment an agent is about to edit, says what is taken."
  [held agent]
  (when-let [others (seq (remove #(= agent (:holder %)) held))]
    (str "Claimed by others (ask the holder before touching these):\n"
         (apply str (for [{:keys [resource holder note expires_at]} others]
                      (str "- " resource " (" holder (when note (str ": " note))
                           ", until " expires_at ")\n")))
         "\n")))

(defn- handoff-event-text
  "One earlier verdict, rendered for a state whose :sees names its sources."
  [spec {:keys [from body data]}]
  (let [st (keyword (:state data))
        role (get-in spec [:states st :role])]
    (str "From " (or from "?")
         (when role (str " (" (name role) ", " (name st) ")"))
         (when-let [v (:verdict data)] (str " [" v "]")) ":\n"
         (if (str/blank? body) "(no message)" body) "\n\n")))

(defn- selected-handoff
  "Verdict bodies from the states `state-id` names in :sees, oldest first.
  States without :sees keep the default previous-turn handoff and the
  history hint; states with :sees get only their named context and no hint,
  so blind roles (ideator-b, the judge) never receive a peer's reasoning."
  [conn spec wf state-id]
  (let [{:keys [sees] :as st} (get-in spec [:states state-id])]
    (when (contains? st :sees)
      (let [ids (set sees)
            events (filter #(contains? ids (keyword (get-in % [:data :state])))
                           (log/history conn {:workflow (:id wf) :kind "verdict" :limit 500}))]
        (apply str (map #(handoff-event-text spec %) events))))))

(defn- turn-text [conn spec wf state from verdict body held]
  (let [{:keys [role prompt on] :as st} (get-in spec [:states state])
        agent (get-in wf [:bindings role])
        sees? (contains? st :sees)
        selected (when sees? (selected-handoff conn spec wf state))]
    (str "Your turn in workflow " (:id wf) " (" (:spec wf) "), state `" (name state)
         "`, as " (name role) ".\n"
         "Goal: " (:goal wf) "\n\n"
         prompt "\n\n"
         (when (and sees? (seq selected))
           (str "Earlier turns selected by the workflow:\n\n" selected))
         (when (and (not sees?) from)
           (str "From " from (when verdict (str " (" (name verdict) ")")) ":\n"
                (if (str/blank? body) "(no message)" body) "\n\n"))
         (when (and (not sees?) (pos? (get-in wf [:ledger :steps] 0)))
           (str "Earlier turns (specs, reviews, answers): call `history` with workflow \""
                (:id wf) "\" and kind [\"verdict\"].\n"))
         (claims-note held agent)
         "When done, call `yield` with workflow \"" (:id wf) "\" and one of: "
         (str/join ", " (map name (keys on))) ".")))

(defn- announce-turn! [conn spec wf state from verdict body]
  (let [role (get-in spec [:states state :role])
        agent (get-in wf [:bindings role])]
    (log/append! conn {:channel (:channel wf) :kind "turn" :from from
                       :to agent :to-role (when-not agent (name role))
                       :subject (str "Your turn: " (:id wf) " / " (name state))
                       :body (turn-text conn spec wf state from verdict body
                                        (claims/active conn (:channel wf)))
                       :workflow (:id wf)
                       :data {:workflow (:id wf) :state (name state) :role (name role)
                              :verdicts (mapv name (keys (get-in spec [:states state :on])))}})))

(defn- announce-end! [conn wf from status why]
  (doseq [agent (distinct (vals (:bindings wf))) :when (not= agent from)]
    (log/append! conn {:channel (:channel wf) :kind "workflow" :from from :to agent
                       :subject (str "Workflow " (:id wf) " " status)
                       :body (or why (str "Workflow " (:id wf) " is " status "."))
                       :workflow (:id wf)
                       :data {:workflow (:id wf) :status status}})))

(defn- normalize-bindings [bindings]
  (into {} (for [[role id] (or bindings {})]
             [(keyword (name role)) (str id)])))

(defn- check-distinct-bindings!
  "When a spec sets :distinct_agents, each role needs its own agent."
  [s bindings]
  (when (:distinct_agents s)
    (let [shared (for [[id pairs] (group-by val bindings)
                       :when (> (count pairs) 1)]
                   (str id " (" (str/join ", " (map (comp name first) pairs)) ")"))]
      (when (seq shared)
        (throw (ex-info (str "workflow " (:name s) " needs a separate agent per role; "
                             "one agent fills more than one role: " (str/join "; " shared))
                        {:code "distinct_agents"}))))))

(defn start!
  "Start spec `spec-name` toward `goal`. `bindings` maps role -> agent id;
  roles left out are filled from agents in the channel that joined with that
  role, or by `role` binding the calling agent. When every role is bound the
  workflow is `active` and its first turn is announced; otherwise it is
  `forming`, waiting for the missing roles to call `join!` with its id."
  [conn agent {:keys [spec goal bindings role]}]
  (let [s (load-spec spec)
        channel (:channel agent)
        given (normalize-bindings bindings)
        caller-role (when (and role (not (str/blank? (str role)))) (keyword (str/trim (str role))))
        _ (when (and caller-role (not (contains? (:roles s) caller-role)))
            (throw (ex-info (str "unknown role " (name caller-role) " in " (:name s))
                            {:code "bad_request"})))
        _ (when (and caller-role (given caller-role) (not= (given caller-role) (:id agent)))
            (throw (ex-info (str "role " (name caller-role) " is already bound to " (given caller-role))
                            {:code "role_taken"})))
        given (cond-> given caller-role (assoc caller-role (:id agent)))
        bound (into {}
                    (for [role (keys (:roles s))
                          :let [assigned (get given role)
                                found (when-not assigned (:id (first (log/agents-with-role conn channel (name role)))))]
                          :when (or assigned found)]
                      [role (or assigned found)]))
        missing (vec (sort (map name (remove #(contains? bound %) (keys (:roles s))))))
        status (if (seq missing) "forming" "active")]
    (when (str/blank? goal) (throw (ex-info "a workflow needs a goal" {:code "bad_request"})))
    (check-distinct-bindings! s bound)
    (doseq [[role id] bound :when (not (log/agent-row conn id))]
      (throw (ex-info (str "agent " id " (for " (name role) ") hasn't joined") {:code "not_found"})))
    (let [id (new-id (:name s))
          now (db/now)
          wf {:id id :channel channel :spec (:name s) :goal goal :state (:start s)
              :status status :bindings bound :ledger empty-ledger}]
      (db/atomic conn
                 (fn []
                   (db/execute! conn ["INSERT INTO workflows
                                         (id, channel, spec, goal, state, status, bindings, ledger,
                                          created_by, created_at, updated_at)
                                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                                      id channel (:name s) goal (name (:start s)) status
                                      (json/write-str bound) (json/write-str empty-ledger)
                                      (:id agent) now now])
                   (log/append! conn {:channel channel :kind "workflow" :from (:id agent)
                                      :subject (str (if (= "forming" status) "Forming " "Started ") id)
                                      :body (if (= "forming" status)
                                              (str goal "\n\nWaiting for roles: " (str/join ", " missing))
                                              goal)
                                      :workflow id
                                      :data (cond-> {:workflow id :status status :bindings bound}
                                              (seq missing) (assoc :missing_roles missing))})
                   (when (= "active" status)
                     (announce-turn! conn s wf (:start s) nil nil nil))))
      (summary (get-workflow conn id)))))

(defn join!
  "An agent joins the forming workflow `workflow` as `role`. When the last
  role is bound the workflow becomes active and the first turn is announced.
  Rejoining a role already bound to the same agent is a no-op."
  [conn agent {:keys [workflow role]}]
  (let [agent-id (:id agent)
        role-name (str/trim (str role))
        role-kw (keyword role-name)]
    (when (str/blank? role-name)
      (throw (ex-info "join needs a role" {:code "bad_request"})))
    (db/atomic conn
               (fn []
                 (let [wf (or (get-workflow conn workflow)
                              (throw (ex-info (str "no workflow " workflow) {:code "not_found"})))
                       s (load-spec (:spec wf))
                       current (get-in wf [:bindings role-kw])]
                   (when-not (contains? (:roles s) role-kw)
                     (throw (ex-info (str "unknown role " role-name " in " (:spec wf)
                                          "; roles: " (str/join ", " (map name (keys (:roles s)))))
                                     {:code "bad_request"})))
                   (cond
                     (= current agent-id)
                     (summary wf)

                     current
                     (throw (ex-info (str "role " role-name " is already bound to " current)
                                     {:code "role_taken"}))

                     (not= "forming" (:status wf))
                     (throw (ex-info (str "workflow " workflow " is " (:status wf)
                                          ", not waiting for agents to join")
                                     {:code "conflict"}))

                     :else
                     (let [bound (assoc (:bindings wf) role-kw agent-id)
                           _ (check-distinct-bindings! s bound)
                           missing (vec (sort (map name (remove #(contains? bound %) (keys (:roles s))))))
                           active? (empty? missing)
                           status (if active? "active" "forming")
                           now (db/now)]
                       (db/execute! conn ["UPDATE workflows SET bindings = ?, status = ?, updated_at = ?
                                           WHERE id = ? AND status = 'forming'"
                                          (json/write-str bound) status now (:id wf)])
                       (when (zero? (db/change-count conn))
                         (throw (ex-info "the workflow moved while you were joining" {:code "conflict"})))
                       (log/append! conn {:channel (:channel wf) :kind "workflow" :from agent-id
                                          :subject (str (if active? "All roles joined: " "Joined ") (:id wf)
                                                        " as " role-name)
                                          :body (if active?
                                                  (str "All roles have joined; workflow " (:id wf) " is active.")
                                                  (str "Waiting for roles: " (str/join ", " missing)))
                                          :workflow (:id wf)
                                          :data (cond-> {:workflow (:id wf) :joined role-name
                                                         :agent agent-id :bindings bound
                                                         :status status}
                                                  (seq missing) (assoc :missing_roles missing))})
                       (when active?
                         (announce-turn! conn s (assoc wf :bindings bound :status "active")
                                         (:start s) nil nil nil))
                       (summary (get-workflow conn workflow)))))))))

(defn yield!
  "The acting agent finishes its turn with `verdict` and a message `body`."
  [conn agent {:keys [workflow verdict body]}]
  (let [wf (or (get-workflow conn workflow)
               (throw (ex-info (str "no workflow " workflow) {:code "not_found"})))
        s (load-spec (:spec wf))
        state (:state wf)
        role (get-in s [:states state :role])
        verdict (keyword (str/trim (str verdict)))]
    (when-not (= "active" (:status wf))
      (throw (ex-info (str "workflow " workflow " is " (:status wf)) {:code "not_active"})))
    (when-not (= (:id agent) (get-in wf [:bindings role]))
      (throw (ex-info (str "it is " (get-in wf [:bindings role]) "'s turn (" (name role)
                           " in state " (name state) "), not yours")
                      {:code "not_your_turn"})))
    (let [{:keys [ok error to ledger gate]} (step s state (:ledger wf) verdict)]
      (when-not ok (throw (ex-info error {:code "bad_verdict"})))
      (let [status (case to :end "done" :halt "halted" "active")]
        (db/atomic
         conn
         (fn []
           (db/execute! conn ["UPDATE workflows SET state = ?, status = ?, ledger = ?, updated_at = ?
                               WHERE id = ? AND state = ? AND status = 'active'"
                              (if (terminal to) (name state) (name to)) status
                              (json/write-str ledger) (db/now) (:id wf) (name state)])
           (when (zero? (db/change-count conn))
             (throw (ex-info "the workflow moved while you were yielding" {:code "conflict"})))
           (log/append! conn {:channel (:channel wf) :kind "verdict" :from (:id agent)
                              :subject (str (:id wf) " / " (name state) ": " (name verdict))
                              :body body :workflow (:id wf)
                              :data {:workflow (:id wf) :state (name state) :verdict (name verdict)
                                     :to (name to) :gate gate}})
           (if (terminal to)
             (announce-end! conn wf (:id agent) status
                            (str "Workflow " (:id wf) " " status
                                 (if gate (str ": " gate) (str " after " (name state) " -> " (name verdict)))
                                 (when-not (str/blank? body) (str "\n\n" body))))
             (announce-turn! conn s (assoc wf :ledger ledger) to (:id agent) verdict body))))
        (cond-> (summary (get-workflow conn workflow))
          gate (assoc :gate gate))))))

(defn control!
  "Human or supervisor control: `stop`, `resume` (optionally at `state`), or
  `rebind` (merge `bindings`). Resuming re-announces the current turn."
  [conn agent {:keys [workflow action state bindings note]}]
  (let [wf (or (get-workflow conn workflow)
               (throw (ex-info (str "no workflow " workflow) {:code "not_found"})))
        s (load-spec (:spec wf))]
    (case action
      "stop"
      (do (db/execute! conn ["UPDATE workflows SET status = 'stopped', updated_at = ? WHERE id = ?"
                             (db/now) (:id wf)])
          (announce-end! conn wf (:id agent) "stopped" note))

      "resume"
      (let [at (if state (keyword state) (:state wf))
            missing (vec (sort (map name (remove #(contains? (:bindings wf) %) (keys (:roles s))))))]
        (when-not (get-in s [:states at])
          (throw (ex-info (str "no state " (name at) " in " (:spec wf)) {:code "bad_request"})))
        (when (seq missing)
          (throw (ex-info (str "workflow " (:id wf) " is still missing role(s) "
                               (str/join ", " missing))
                          {:code "unbound_roles"})))
        (db/execute! conn ["UPDATE workflows SET status = 'active', state = ?, updated_at = ? WHERE id = ?"
                           (name at) (db/now) (:id wf)])
        (announce-turn! conn s (get-workflow conn workflow) at (:id agent) nil note))

      "rebind"
      (let [merged (merge (:bindings wf) (normalize-bindings bindings))
            _ (check-distinct-bindings! s merged)
            missing (vec (sort (map name (remove #(contains? merged %) (keys (:roles s))))))
            active? (and (= "forming" (:status wf)) (empty? missing))
            status (if active? "active" (:status wf))]
        (db/execute! conn ["UPDATE workflows SET bindings = ?, status = ?, updated_at = ? WHERE id = ?"
                           (json/write-str merged) status (db/now) (:id wf)])
        (cond
          active? (announce-turn! conn s (assoc wf :bindings merged :status "active")
                                  (:start s) nil nil note)
          (= "active" (:status wf))
          (announce-turn! conn s (get-workflow conn workflow) (:state wf) (:id agent) nil note)))

      (throw (ex-info "action must be stop, resume or rebind" {:code "bad_request"})))
    (summary (get-workflow conn workflow))))
