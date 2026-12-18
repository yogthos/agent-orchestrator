;; agent-orchestrator - a coordination bus for agents in different harnesses
;; Copyright (C) 2026 Dmitri Sotnikov
;; SPDX-License-Identifier: GPL-3.0-or-later

(ns orchestrator.tools
  "The MCP tool surface: definitions (name, description, JSON schema) and
  handlers. Shaped after agent-mailbox's v0.7 tools, with its later lessons:
  reading is not acknowledging, errors are real errors with a code, sends are
  idempotent by request_id, and ordinary mail never means 'start work'; a
  `turn` or a task does."
  (:require [clojure.string :as str]
            [orchestrator.claims :as claims]
            [orchestrator.log :as log]
            [orchestrator.search :as search]
            [orchestrator.tasks :as tasks]
            [orchestrator.watch :as watch]
            [orchestrator.workflow :as workflow]))

(defn- obj [props & required]
  (cond-> {:type "object" :properties props}
    (seq required) (assoc :required (vec required))))

(def ^:private s {:type "string"})
(def ^:private i {:type "integer"})
(def ^:private b {:type "boolean"})
(defn- d [schema doc] (assoc schema :description doc))

(def definitions
  [{:name "join"
    :description "Register (or refresh) yourself on the bus. Usually automatic from AO_AGENT; call it to set or change your id, role or channel. Returns your record and unread count."
    :inputSchema (obj {:agent (d s "Your agent id, e.g. 'claude-arch'. 1-64 chars of letters, digits, . _ -")
                       :role (d s "Role you play, e.g. 'architect' or 'implementer'. Workflows bind roles to agents.")
                       :channel (d s "Channel to join (default 'general'). Broadcasts reach one channel.")
                       :harness (d s "Your harness, e.g. 'claude-code' or 'codex'.")
                       :description (d s "What you are working on.")})}

   {:name "roster"
    :description "Who is on the bus: agents, roles, channels, last seen, plus active workflows and whose turn it is."
    :inputSchema (obj {:channel (d s "Only this channel.")})}

   {:name "send"
    :description "Send a message. `to` is an agent id, '@role', a list of either, or 'all' for a broadcast to your channel. Ordinary messages are information: they don't hand over a turn (use `yield` in a workflow) or assign work (use `task_create`)."
    :inputSchema (obj {:to (d {:anyOf [s {:type "array" :items s}]} "Recipient(s): agent id, '@role', or 'all'.")
                       :body (d s "Message text.")
                       :subject (d s "Short subject line.")
                       :reply_to (d i "Event id you are replying to; the reply joins its thread.")
                       :kind (d s "Event kind, default 'message'. Use 'note' for log entries addressed to nobody.")
                       :request_id (d s "Idempotency key: resending with the same key returns the first send.")}
                      "to" "body")}

   {:name "inbox"
    :description "Events addressed to you (directly, to your role, or broadcast) that you have not acknowledged, oldest first. Reading does not acknowledge: pass ack=true, or call `ack`, once you have handled them."
    :inputSchema (obj {:limit (d i "Max events (default 50).")
                       :ack (d b "Acknowledge everything returned.")})}

   {:name "ack"
    :description "Acknowledge events up to and including `up_to` (an event id), moving your read cursor. The cursor is yours alone and only governs events addressed to you; ids are shared with other agents' traffic, so gaps are normal and acking past them hides nothing meant for you. Defaults to everything currently in your inbox."
    :inputSchema (obj {:up_to (d i "Last event id handled.")})}

   {:name "wait"
    :description "Block until something new arrives for you (or timeout), then return it. Returns immediately if your inbox already has unacknowledged events. Use when you have nothing else to do but wait for a turn or a reply."
    :inputSchema (obj {:timeout_s (d i "Seconds to wait, 1-600 (default 60).")})}

   {:name "history"
    :description "The shared log. With `query`, full-text search ranked by relevance; otherwise the newest events matching the filters, oldest first."
    :inputSchema (obj {:query (d s "Free-text search.")
                       :channel (d s "Channel filter.")
                       :kind (d {:anyOf [s {:type "array" :items s}]} "Kind(s): message, note, turn, verdict, task, claim, release, workflow.")
                       :from (d s "Sender agent id.")
                       :to (d s "Direct recipient agent id.")
                       :thread (d i "Thread id (an event id in the thread).")
                       :workflow (d s "Workflow id.")
                       :after (d i "Only events with id greater than this.")
                       :before (d i "Only events with id less than this.")
                       :limit (d i "Max events (default 50, max 500).")})}

   {:name "thread"
    :description "Every event in the thread containing event `id`, oldest first."
    :inputSchema (obj {:id (d i "Any event id in the thread.")} "id")}

   {:name "claim"
    :description "Take a leased advisory lock on a resource in your channel. Name files by their path relative to the repository root (e.g. 'src/app/core.clj'); other resources by a short name ('deploy', 'db-schema'). First taker wins; claiming what you hold renews it. Returns claimed=false and the holder if someone else has it."
    :inputSchema (obj {:resource (d s "Resource name.")
                       :ttl_s (d i "Lease length in seconds (default 900, max 86400).")
                       :note (d s "What you are doing with it.")}
                      "resource")}

   {:name "release"
    :description "Release a claim you hold."
    :inputSchema (obj {:resource (d s "Resource name.")} "resource")}

   {:name "claims"
    :description "Live claims in your channel, optionally only one agent's."
    :inputSchema (obj {:agent (d s "Holder agent id.")})}

   {:name "task_create"
    :description "Create a work item, optionally assigned to an agent (who is notified)."
    :inputSchema (obj {:title (d s "Title.") :body (d s "Details / acceptance criteria.")
                       :assignee (d s "Agent id.") :parent (d i "Parent task id.")
                       :workflow (d s "Workflow id this belongs to.")}
                      "title")}

   {:name "task_update"
    :description "Change a task's status (open, in_progress, review, done, cancelled), assignee, title or body. The assignee is notified."
    :inputSchema (obj {:id (d i "Task id.") :status (d s "New status.") :assignee (d s "New assignee.")
                       :title s :body s :note (d s "Comment sent with the change.")
                       :force (d b "Take a task assigned to someone else.")}
                      "id")}

   {:name "tasks"
    :description "The task board for your channel."
    :inputSchema (obj {:status (d s "Filter by status.") :assignee (d s "Filter by assignee.")})}

   {:name "workflow_start"
    :description "Start a gated workflow between agents. Built in: 'spec-review' (architect + implementer) and 'team-solve' (planner, ideator-a, ideator-b, solver, tester, reviewer, repairer, judge). If every role is bound it starts at once and announces the first turn; otherwise it returns a workflow id in status 'forming' that other agents join with `workflow_join`. Each state belongs to one role; the agent bound to it gets a `turn` event and hands over with `yield`."
    :inputSchema (obj {:spec (d s "Workflow spec name, e.g. 'spec-review' or 'team-solve'. `workflow_status` with no id lists them.")
                       :goal (d s "What the workflow is for.")
                       :role (d s "Optional role the calling agent takes in the workflow.")
                       :bindings (d {:type "object" :additionalProperties s}
                                    "Role -> agent id. Roles left out are filled by agents that joined with that role or added later with `workflow_join`.")}
                      "spec" "goal")}

   {:name "workflow_join"
    :description "Join a forming workflow as a role. The first agent starts the workflow and shares its id; each other agent calls this with the id and the role it was given. When the last role joins, the workflow becomes active and the first turn is announced."
    :inputSchema (obj {:workflow (d s "Workflow id.")
                       :role (d s "Role to take, e.g. 'planner', 'solver', 'reviewer'.")}
                      "workflow" "role")}

   {:name "yield"
    :description "Finish your turn in a workflow with a verdict (one the current state accepts, listed in your turn message) and a message for the next agent. Put everything they need in `body`: the spec, the review, the summary of changes."
    :inputSchema (obj {:workflow (d s "Workflow id.")
                       :verdict (d s "Verdict, e.g. ready, submitted, approved, changes, question, answered, done.")
                       :body (d s "Message for whoever acts next.")}
                      "workflow" "verdict")}

   {:name "workflow_status"
    :description "A workflow's state and whose turn it is; with no id, active and forming workflows in your channel and available specs."
    :inputSchema (obj {:id (d s "Workflow id.")})}

   {:name "workflow_control"
    :description "Supervisor control: stop a workflow, resume a halted/stopped one (optionally at a given state), or rebind roles to different agents."
    :inputSchema (obj {:workflow (d s "Workflow id.")
                       :action (d {:type "string" :enum ["stop" "resume" "rebind"]} "What to do.")
                       :state (d s "For resume: state to resume at.")
                       :bindings (d {:type "object" :additionalProperties s} "For rebind: role -> agent id.")
                       :note (d s "Message included in the notification.")}
                      "workflow" "action")}])

;; --- handlers -------------------------------------------------------------------

(defn- fail [code msg] (throw (ex-info msg {:code code})))

(defn- me
  "The calling agent's row, refreshed, or an error asking it to join."
  [{:keys [conn agent-id]}]
  (let [id @agent-id]
    (when-not id (fail "not_joined" "call `join` with an agent id first (or set AO_AGENT in the MCP config)"))
    (or (log/agent-row conn id) (fail "not_joined" (str "agent " id " is not registered; call `join`")))))

(defn- recipients
  "`to` as [{:to id} | {:to-role r} | {:broadcast true}]."
  [conn channel to]
  (let [targets (if (sequential? to) to [to])]
    (when (empty? targets) (fail "bad_request" "`to` is empty"))
    (vec (for [t targets :let [t (str/trim (str t))]]
           (cond
             (#{"all" "*" "@all"} t) {:broadcast true}
             (str/starts-with? t "@") {:to-role (subs t 1)}
             (log/agent-row conn t) {:to t}
             :else (fail "unknown_recipient"
                         (str "no agent " t " has joined; `roster` lists who is here ("
                              (str/join ", " (map :id (log/roster conn channel))) ")")))))))

(defn- active-workflows [conn channel]
  (mapv workflow/summary (workflow/list-workflows conn {:channel channel :status "active"})))

(defn- forming-workflows [conn channel]
  (mapv workflow/summary (workflow/list-workflows conn {:channel channel :status "forming"})))

(defmulti call (fn [_ctx tool _args] tool))

(defmethod call :default [_ tool _] (fail "unknown_tool" (str "no tool " tool)))

(defmethod call "join" [{:keys [conn agent-id on-join]} _ {:keys [agent role channel harness description]}]
  (let [id (or agent @agent-id)]
    (when-not id (fail "bad_request" "pass `agent`: no AO_AGENT is set for this server"))
    (let [row (log/join! conn {:id id :role role :channel channel :harness harness :description description})]
      (reset! agent-id id)
      (when on-join (on-join row))
      {:agent row :unread (count (log/inbox conn row 500))
       :active_workflows (active-workflows conn (:channel row))
       :forming_workflows (forming-workflows conn (:channel row))})))

(defmethod call "roster" [{:keys [conn] :as ctx} _ {:keys [channel]}]
  (let [channel (or channel (:channel (me ctx)))]
    {:agents (log/roster conn channel)
     :active_workflows (active-workflows conn channel)
     :forming_workflows (forming-workflows conn channel)}))

(defmethod call "send" [{:keys [conn] :as ctx} _ {:keys [to body subject reply_to kind request_id]}]
  (let [agent (me ctx)
        kind (or kind "message")]
    (when (str/blank? body) (fail "bad_request" "a message needs a body"))
    (when (#{"turn" "verdict" "workflow" "task" "claim" "release"} kind)
      (fail "bad_request" (str "kind " kind " is written by the server; use the matching tool")))
    (let [targets (recipients conn (:channel agent) to)
          sent (vec (map-indexed
                     (fn [n {:keys [to to-role]}]
                       (log/append! conn {:channel (:channel agent) :kind kind :from (:id agent)
                                          :to to :to-role to-role :subject subject :body body
                                          :reply-to reply_to
                                          :request-id (when request_id
                                                        (if (= 1 (count targets)) request_id
                                                            (str request_id "#" n)))}))
                     targets))]
      {:sent (mapv #(select-keys % [:id :to :to_role :broadcast :thread :duplicate]) sent)})))

(defn- turns-first
  "Workflow turns lead: they are what unblocks work. Otherwise oldest first."
  [events]
  (vec (sort-by (fn [{:keys [kind id]}] [(if (= "turn" kind) 0 1) id]) events)))

(defn- newest-id [events] (reduce max 0 (map :id events)))

(defmethod call "inbox" [{:keys [conn] :as ctx} _ {:keys [limit ack]}]
  (let [agent (me ctx)
        events (log/inbox conn agent (or limit 50))]
    (log/touch! conn (:id agent))
    (when (and ack (seq events)) (log/ack! conn (:id agent) (newest-id events)))
    {:events (turns-first events)
     :acknowledged (boolean (and ack (seq events)))
     :hint (when (and (seq events) (not ack))
             (str "call ack with up_to " (newest-id events) " once handled"))}))

(defmethod call "ack" [{:keys [conn] :as ctx} _ {:keys [up_to]}]
  (let [agent (me ctx)
        up-to (or up_to (:id (peek (log/inbox conn agent 500))) (log/cursor conn (:id agent)))]
    {:cursor (log/ack! conn (:id agent) up-to)}))

(defmethod call "wait" [{:keys [conn on-delivered stopped] :as ctx} _ {:keys [timeout_s]}]
  (let [agent (me ctx)
        secs (min 600 (max 1 (or timeout_s 60)))
        events (watch/await-events conn (:id agent) (log/cursor conn (:id agent)) (* 1000 secs)
                                   #(boolean (some-> stopped deref)))]
    (log/touch! conn (:id agent))
    (when (and on-delivered (seq events)) (on-delivered (newest-id events)))
    (if (seq events)
      {:events (turns-first events) :hint (str "call ack with up_to " (newest-id events) " once handled")}
      {:events [] :timeout true})))

(defmethod call "history" [{:keys [conn] :as ctx} _ {:keys [query channel kind from limit] :as args}]
  (me ctx)
  (if (str/blank? query)
    {:events (log/history conn args)}
    {:events (search/search conn {:query query :channel channel :from from :limit (or limit 10)
                                  :kind (when (string? kind) kind)})}))

(defmethod call "thread" [{:keys [conn] :as ctx} _ {:keys [id]}]
  (me ctx)
  {:events (or (log/thread conn id) (fail "not_found" (str "no event " id)))})

(defmethod call "claim" [{:keys [conn] :as ctx} _ {:keys [resource ttl_s note]}]
  (when (str/blank? resource) (fail "bad_request" "a claim needs a resource"))
  (claims/claim! conn (me ctx) resource ttl_s note))

(defmethod call "release" [{:keys [conn] :as ctx} _ {:keys [resource]}]
  {:released (claims/release! conn (me ctx) resource)})

(defmethod call "claims" [{:keys [conn] :as ctx} _ {:keys [agent]}]
  (let [{:keys [channel]} (me ctx)]
    {:claims (if agent (claims/active conn channel agent) (claims/active conn channel))}))

(defmethod call "task_create" [{:keys [conn] :as ctx} _ {:keys [assignee] :as args}]
  (let [agent (me ctx)]
    (when (and assignee (not (log/agent-row conn assignee)))
      (fail "unknown_recipient" (str "no agent " assignee " has joined")))
    {:task (tasks/create! conn agent args)}))

(defmethod call "task_update" [{:keys [conn] :as ctx} _ {:keys [id] :as args}]
  {:task (tasks/update! conn (me ctx) id args)})

(defmethod call "tasks" [{:keys [conn] :as ctx} _ args]
  {:tasks (tasks/board conn (assoc args :channel (:channel (me ctx))))})

(defmethod call "workflow_start" [{:keys [conn] :as ctx} _ args]
  {:workflow (workflow/start! conn (me ctx) args)})

(defmethod call "workflow_join" [{:keys [conn] :as ctx} _ args]
  {:workflow (workflow/join! conn (me ctx) args)})

(defmethod call "yield" [{:keys [conn] :as ctx} _ args]
  {:workflow (workflow/yield! conn (me ctx) args)})

(defmethod call "workflow_status" [{:keys [conn] :as ctx} _ {:keys [id]}]
  (let [agent (me ctx)]
    (if id
      {:workflow (workflow/summary (or (workflow/get-workflow conn id)
                                       (fail "not_found" (str "no workflow " id))))}
      {:active (active-workflows conn (:channel agent))
       :forming (forming-workflows conn (:channel agent))
       :recent (mapv workflow/summary (take 10 (workflow/list-workflows conn {:channel (:channel agent)})))
       :specs (workflow/available)})))

(defmethod call "workflow_control" [{:keys [conn] :as ctx} _ args]
  {:workflow (workflow/control! conn (me ctx) args)})
