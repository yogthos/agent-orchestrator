;; agent-orchestrator - a coordination bus for agents in different harnesses
;; Copyright (C) 2026 Dmitri Sotnikov
;; SPDX-License-Identifier: GPL-3.0-or-later

(ns orchestrator.main
  "Command line.

    agent-orchestrator mcp                      stdio MCP server (what harnesses run)
    agent-orchestrator watch --agent ID [--after EVENT-ID] [--timeout S]
                                                block until new events for ID; exit 2, describe
                                                them on stderr and print the newest id on stdout
                                                (Claude Code asyncRewake hook, opencode plugin)
    agent-orchestrator brief --agent ID         unread summary for a SessionStart hook
    agent-orchestrator brief --agent ID --stop-hook
                                                Stop hook: block for actionable unread mail
                                                when no background work is active
    agent-orchestrator send --to ID [--from human] [--subject S] TEXT...
    agent-orchestrator history [--limit N] [--query Q] [--workflow W]
    agent-orchestrator roster
    agent-orchestrator hook-agent --agent DEFAULT [--record] [--session]
                                                resolve a Claude hook's current agent from stdin;
                                                --record saves a successful join for its session,
                                                --session prints its validated session id
    agent-orchestrator call TOOL [JSON-ARGS] [--agent ID]
                                                call any MCP tool from a shell; prints its JSON

  Environment: AO_DB (database file, default ~/.agent-orchestrator/orchestrator.sqlite3),
  AO_AGENT / AO_ROLE / AO_CHANNEL / AO_HARNESS (identity for `mcp`; --agent
  defaults to AO_AGENT), AO_PUSH=off to disable channel notifications."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [orchestrator.db :as db]
            [orchestrator.log :as log]
            [orchestrator.mcp :as mcp]
            [orchestrator.search :as search]
            [orchestrator.watch :as watch]
            [orchestrator.workflow :as workflow])
  (:import [java.io BufferedReader InputStreamReader]))

(defn- env [k] (not-empty (System/getenv k)))

(defn db-path []
  (or (env "AO_DB")
      (str (or (env "AO_HOME") (str (System/getProperty "user.home") "/.agent-orchestrator"))
           "/orchestrator.sqlite3")))

(defn- parse-args
  "--key value pairs and bare flags into a map; the rest as :args."
  [args]
  (loop [[a & more :as args] args opts {} rest-args []]
    (cond
      (empty? args) (assoc opts :args rest-args)
      (str/starts-with? a "--")
      (let [k (keyword (subs a 2))]
        (if (or (empty? more) (str/starts-with? (first more) "--"))
          (recur more (assoc opts k true) rest-args)
          (recur (rest more) (assoc opts k (first more)) rest-args)))
      :else (recur more opts (conj rest-args a)))))

(defn- die [msg]
  (binding [*out* *err*] (println msg))
  (System/exit 1))

(defn- agent-of [conn {:keys [agent]}]
  (let [id (or agent (env "AO_AGENT") (die "pass --agent or set AO_AGENT"))]
    (or (log/agent-row conn id) (die (str "agent " id " has not joined")))))

(defn hook-agent
  "Resolve the bus id for a Claude hook session, optionally recording a join."
  [root input default record?]
  (let [{:keys [session_id tool_input]} (try
                                          (json/read-str (str input) :key-fn keyword)
                                          (catch Throwable _ {}))
        session? (log/valid-id? session_id)
        file (when (and root session?)
               (io/file (str root) "session-agents" session_id))
        saved (when (and file (.isFile file))
                (let [id (str/trim (slurp file))]
                  (when (log/valid-id? id) id)))
        requested (when record? (:agent tool_input))
        id (or (when (log/valid-id? requested) requested) saved default)]
    (when (and file record? (log/valid-id? id))
      (.mkdirs (.getParentFile file))
      (spit file id))
    id))

(defn- run-hook-agent [_ {:keys [record agent session]}]
  (let [default (or agent (env "AO_AGENT") (die "pass --agent or set AO_AGENT"))
        input (slurp *in*)]
    (if session
      (let [id (:session_id (try
                              (json/read-str input :key-fn keyword)
                              (catch Throwable _ {})))]
        (when (log/valid-id? id) (println id)))
      (println (hook-agent (env "CLAUDE_PLUGIN_DATA") input default (boolean record))))))

(defn- one-line [{:keys [id kind from subject body at]}]
  (let [text (str/replace (str (or subject body)) #"\s+" " ")]
    (str "#" id " " (subs (str at) 0 (min 19 (count (str at)))) " " kind " " from ": "
         (if (> (count text) 100) (str (subs text 0 100) "…") text))))

;; --- commands --------------------------------------------------------------------

(defn- run-mcp [conn _opts]
  (let [id (env "AO_AGENT")]
    (when id
      (log/join! conn {:id id :role (env "AO_ROLE") :channel (env "AO_CHANNEL")
                       :harness (env "AO_HARNESS")}))
    (let [out (java.io.PrintStream. System/out true "UTF-8")
          write! (fn [^String line] (locking out (.println out line) (.flush out)))
          ctx (mcp/context conn id write!)]
      (mcp/serve! ctx (BufferedReader. (InputStreamReader. System/in "UTF-8"))
                  {:push? (not= "off" (env "AO_PUSH"))}))))

(defn- run-watch
  "Only events newer than now (and past the cursor) count, so unread mail
  that is already known doesn't re-wake the agent in a loop. A caller that
  loops passes --after with the id the previous run printed, so nothing that
  arrives between two runs is missed. On a wake, the newest id goes to stdout
  and the description to stderr."
  [conn {:keys [timeout] :as opts}]
  (let [agent (agent-of conn opts)
        after (max (log/cursor conn (:id agent))
                   (if-let [a (:after opts)] (parse-long (str a)) (log/max-id conn)))
        events (watch/await-events conn (:id agent) after
                                   (when timeout (* 1000 (parse-long (str timeout)))))]
    (if (seq events)
      (do (binding [*out* *err*]
            (println (str "New on the agent bus for " (:id agent) ":\n\n"
                          (str/join "\n\n---\n\n" (map watch/describe events))
                          "\n\nHandle these (use the agent-orchestrator tools), then ack up to "
                          (:id (peek events)) ".")))
          (println (:id (peek events)))
          (System/exit 2))
      (System/exit 0))))

(defn- brief-text [conn agent]
  (let [events (log/inbox conn agent 500)
        turns (filter #(= "turn" (:kind %)) events)
        mine (filter #(= (:id agent) (:turn_of %))
                     (map workflow/summary (workflow/list-workflows conn {:channel (:channel agent)
                                                                         :status "active"})))]
    (when (or (seq events) (seq mine))
      (str "Agent bus (" (:id agent) ", channel " (:channel agent) "): "
           (count events) " unacknowledged event(s)"
           (when (seq turns) ", including a workflow turn") ".\n"
           (str/join "\n" (map one-line (take 10 events)))
           (when (> (count events) 10) (str "\n… and " (- (count events) 10) " more"))
           (when (seq mine)
             (str "\nYour turn in: " (str/join ", " (map #(str (:id %) " (" (:state %) ")") mine))))
           "\nUse the agent-orchestrator `inbox` tool to read them."))))

(defn stop-decision
  "A Stop hook block for actionable unread events, unless background work is active."
  [conn agent input]
  (when (and (not (:stop_hook_active input))
             (empty? (:background_tasks input)))
    (let [events (log/inbox conn agent 500)
          pressing (filter #(or (= "turn" (:kind %)) (= (:id agent) (:to %))) events)]
      (when (seq pressing)
        (json/write-str {:decision "block" :reason (brief-text conn agent)})))))

(defn- run-brief [conn {:keys [stop-hook agent]}]
  (let [id (or agent (env "AO_AGENT") (die "pass --agent or set AO_AGENT"))]
    (when-let [agent-row (log/agent-row conn id)]
      (if stop-hook
        (let [input (try (json/read-str (slurp *in*) :key-fn keyword) (catch Throwable _ {}))]
          (some->> (stop-decision conn agent-row input) println))
        (some-> (brief-text conn agent-row) println)))))

(defn- run-send [conn {:keys [to from subject args]}]
  (when-not to (die "send needs --to"))
  (let [from (or from "human")
        agent (or (log/agent-row conn from) (log/join! conn {:id from :role "human" :harness "cli"}))
        body (str/join " " args)]
    (when (str/blank? body) (die "send needs a message"))
    (let [target (cond (= "all" to) {} (str/starts-with? to "@") {:to-role (subs to 1)} :else {:to to})
          e (log/append! conn (merge {:channel (:channel agent) :kind "message" :from from
                                      :subject subject :body body} target))]
      (println "sent #" (:id e)))))

(defn- run-history [conn {:keys [limit query workflow]}]
  (let [limit (if limit (parse-long (str limit)) 30)
        events (if query
                 (search/search conn {:query query :limit limit})
                 (log/history conn {:limit limit :workflow workflow}))]
    (doseq [e events] (println (one-line e)))))

(defn- run-roster [conn _]
  (doseq [{:keys [id channel role harness last_seen]} (log/roster conn)]
    (println (str id " [" channel "] " (or role "-") " " (or harness "") " last seen " last_seen)))
  (doseq [w (workflow/list-workflows conn {:status "active"})
          :let [s (workflow/summary w)]]
    (println (str "workflow " (:id s) " " (:state s) " turn of " (:turn_of s) ": " (:goal s))))
  (doseq [w (workflow/list-workflows conn {:status "forming"})
          :let [s (workflow/summary w)]]
    (println (str "workflow " (:id s) " forming, waiting for "
                  (str/join ", " (:missing_roles s)) ": " (:goal s)))))

(defn- run-call
  "Any tool, from a shell: what the MCP server would answer, as JSON."
  [conn {:keys [agent args]}]
  (let [[tool json-args] args
        id (or agent (env "AO_AGENT"))
        _ (when-not tool (die "call needs a tool name"))
        tool-args (if json-args
                    (try (json/read-str json-args :key-fn keyword)
                         (catch Throwable _ (die "arguments must be a JSON object")))
                    {})
        ctx (mcp/context conn id (fn [_]))
        {:keys [content isError]} (mcp/call-tool ctx tool tool-args)]
    (println (:text (first content)))
    (when isError (System/exit 1))))

(defn -main [& argv]
  (let [[cmd & args] argv
        opts (parse-args args)
        f (case cmd
            "mcp" run-mcp
            "watch" run-watch
            "brief" run-brief
            "send" run-send
            "history" run-history
            "roster" run-roster
            "hook-agent" run-hook-agent
            "call" run-call
            (do (println (:doc (meta (find-ns 'orchestrator.main)))) (System/exit (if cmd 1 0))))
        conn (db/open! (db-path))]
    (f conn opts)
    (System/exit 0)))
