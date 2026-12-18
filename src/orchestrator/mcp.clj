;; agent-orchestrator - a coordination bus for agents in different harnesses
;; Copyright (C) 2026 Dmitri Sotnikov
;; SPDX-License-Identifier: GPL-3.0-or-later

(ns orchestrator.mcp
  "The MCP server on stdin/stdout: JSON-RPC 2.0, one message per line.
  Adapted from samizdat's ACP agent loop (acp/samizdat/acp/main.clj) and
  samizdat.mcp.transport's encoding. stdout is the protocol, so nothing else
  may print there; diagnostics go to stderr.

  Push: the server declares Claude Code's experimental `claude/channel`
  capability, and a watcher thread sends `notifications/claude/channel` when
  something arrives for this agent, so a Claude Code session started with
  `--dangerously-load-development-channels server:<name>` takes a turn without
  polling. Clients that don't know the capability ignore the notification;
  they use `wait`, `inbox` or the `watch`/`brief` hook commands instead."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [orchestrator.log :as log]
            [orchestrator.tools :as tools]
            [orchestrator.watch :as watch])
  (:import [java.io BufferedReader]))

(def server-info {:name "agent-orchestrator" :version "0.1.0"})

(def supported-versions #{"2024-11-05" "2025-03-26" "2025-06-18" "2025-11-25"})

(def instructions
  "Agent coordination bus shared with agents in other harnesses.
- You are identified by AO_AGENT; `join` sets or changes your id/role/channel.
- New messages, workflow turns and task changes addressed to you may be pushed into your session. Otherwise check `inbox`, or `wait` when idle.
- Reading is not acknowledging: after handling events, `ack` them (or inbox with ack=true).
- Starting a workflow with several agents: the first agent calls `workflow_start` (optionally with its own `role`) and shares the returned workflow id; every other agent calls `workflow_join` with that id and its role. The workflow starts once every role is bound.
- In a workflow, act only on your turn. Finish it with `yield` (workflow id + one of the listed verdicts) and put everything the next agent needs in its body.
- Use `claim` before editing shared files another agent may touch; `release` after.
- `history` searches the shared log; use it to recover context instead of asking again.
- Don't send acknowledgements or thanks as messages; only send what the recipient needs to act on.")

(defn- err-log [& xs]
  (binding [*out* *err*] (apply println "agent-orchestrator:" xs)))

(defn- send! [{:keys [write!]} msg]
  (write! (json/write-str msg :escape-slash false)))

(defn- respond! [ctx id result] (send! ctx {:jsonrpc "2.0" :id id :result result}))

(defn- rpc-error! [ctx id code message]
  (send! ctx {:jsonrpc "2.0" :id id :error {:code code :message (str message)}}))

(defn tool-result [value]
  {:content [{:type "text" :text (json/write-str value :escape-slash false)}]})

(defn tool-error [code message]
  {:content [{:type "text" :text (str "error [" code "]: " message)}]
   :isError true})

(defn call-tool
  "Run a tool, turning any failure into an MCP tool error (never a
  success-shaped result)."
  [ctx tool args]
  (try
    (tool-result (tools/call ctx tool (or args {})))
    (catch clojure.lang.ExceptionInfo e
      (tool-error (or (:code (ex-data e)) "error") (ex-message e)))
    (catch Throwable e
      (err-log "tool" tool "failed:" (ex-message e))
      (tool-error "internal" (or (ex-message e) (str e))))))

;; --- push ----------------------------------------------------------------------

(defn- meta-of
  "Channel meta: string values, keys of [A-Za-z0-9_] only (others are dropped)."
  [{:keys [id kind from workflow thread]}]
  (cond-> {"event_id" (str id) "kind" (str kind)}
    from (assoc "from" from)
    workflow (assoc "workflow" workflow)
    thread (assoc "thread" (str thread))))

(defn push!
  "Notify the client about `events` (already filtered for this agent)."
  [ctx events]
  (when (seq events)
    (let [turns (filter #(= "turn" (:kind %)) events)
          head (if (= 1 (count events))
                 ""
                 (str (count events) " new events on the agent bus"
                      (when (seq turns) " (including your turn in a workflow)") ":\n\n"))
          content (str head (str/join "\n\n---\n\n" (map watch/describe events))
                       "\n\n(ack up to " (:id (last events)) " once handled)")]
      (send! ctx {:jsonrpc "2.0" :method "notifications/claude/channel"
                  :params {:content content :meta (meta-of (last events))}}))))

(defn start-watcher!
  "Follow the log for events addressed to this agent and push them. Starts
  from the newest event when it begins, so history never triggers a push;
  only unacknowledged mail at startup gets one summary."
  [{:keys [conn agent-id delivered stopped] :as ctx}]
  (future
    (try
      (loop []
        (when-not @stopped
          (if-let [id @agent-id]
            (let [events (watch/await-events conn id @delivered 5000 #(deref stopped))]
              (when (seq events)
                ;; Coalesce a burst into one notification.
                (Thread/sleep 300)
                (let [events (log/visible-since conn (log/agent-row conn id) @delivered 20)
                      newest (:id (peek events))]
                  (when (and (seq events) (> newest @delivered))
                    (swap! delivered max newest)
                    (push! ctx events)))))
            (Thread/sleep 1000))
          (recur)))
      (catch Throwable e
        (err-log "watcher stopped:" (ex-message e))))))

(defn- startup-summary!
  "Mail that was waiting before this session started gets one short push
  rather than a replay of every event."
  [{:keys [conn agent-id] :as ctx}]
  (when-let [agent (some->> @agent-id (log/agent-row conn))]
    (let [events (log/inbox conn agent 500)
          turns (filter #(= "turn" (:kind %)) events)]
      (when (seq events)
        (send! ctx {:jsonrpc "2.0" :method "notifications/claude/channel"
                    :params {:content (str "You have " (count events) " unacknowledged event(s) on the agent bus"
                                           (when (seq turns) ", including a workflow turn")
                                           ". Call `inbox` to read them.")
                             :meta {"kind" "summary" "unread" (str (count events))}}})))))

;; --- protocol ------------------------------------------------------------------

(defn- initialize-result [{:keys [protocolVersion]}]
  {:protocolVersion (if (supported-versions protocolVersion) protocolVersion "2025-06-18")
   :capabilities {:tools {:listChanged false}
                  :experimental {"claude/channel" {}}}
   :serverInfo server-info
   :instructions instructions})

(defn handle!
  "One message from the client."
  [ctx {:keys [id method params] :as msg}]
  (cond
    (and id (nil? method)) nil                     ; a reply to us; we send no requests
    (= "initialize" method) (respond! ctx id (initialize-result params))
    (= "ping" method) (respond! ctx id {})
    (= "tools/list" method) (respond! ctx id {:tools tools/definitions})
    (= "tools/call" method)
    ;; On its own thread: `wait` blocks, and pings must still be answered.
    (let [f (future
              (try (respond! ctx id (call-tool ctx (:name params) (:arguments params)))
                   (catch Throwable e (rpc-error! ctx id -32603 (ex-message e)))))]
      (swap! (:in-flight ctx) #(conj (filterv (complement realized?) %) f))
      f)
    (#{"resources/list" "prompts/list"} method)
    (respond! ctx id (if (= method "resources/list") {:resources []} {:prompts []}))
    (= "notifications/initialized" method) (when (:push? ctx) (startup-summary! ctx))
    (and method (str/starts-with? method "notifications/")) nil
    id (rpc-error! ctx id -32601 (str "unknown method " method))
    :else nil))

(defn context
  "Server state: the connection, who we are, and the push watermark."
  [conn agent-id write!]
  (let [delivered (atom (log/max-id conn))
        ctx {:conn conn :agent-id (atom agent-id) :write! write! :in-flight (atom [])
             :delivered delivered :stopped (atom false)}]
    (assoc ctx
           ;; Events a `wait` returned were seen; don't also push them.
           :on-delivered (fn [id] (swap! delivered max id)))))

(defn serve!
  "Read client messages from `in` until it closes."
  [ctx ^BufferedReader in {:keys [push?]}]
  (let [ctx (assoc ctx :push? push?)
        watcher (when push? (start-watcher! ctx))]
    (loop []
      (when-let [line (.readLine in)]
        (when-not (str/blank? line)
          (if-let [msg (try (json/read-str line :key-fn keyword) (catch Throwable _ nil))]
            (try (handle! ctx msg)
                 (catch Throwable e (err-log (ex-message e))))
            (rpc-error! ctx nil -32700 "parse error")))
        (recur)))
    ;; The client closed stdin. Let calls already running finish writing
    ;; (a write that was made should be answered), but don't wait out a `wait`.
    (reset! (:stopped ctx) true)
    (doseq [f @(:in-flight ctx)] (deref f 5000 nil))
    (when watcher (future-cancel watcher))))
