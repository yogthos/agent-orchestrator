;; agent-orchestrator - a coordination bus for agents in different harnesses
;; Copyright (C) 2026 Dmitri Sotnikov
;; SPDX-License-Identifier: GPL-3.0-or-later

(ns orchestrator.main
  "Command line.

    agent-orchestrator mcp                      stdio MCP server (what harnesses run)
    agent-orchestrator watch --agent ID         block until new events for ID; exit 2 and
                                                describe them on stderr (Claude Code asyncRewake hook)
    agent-orchestrator brief --agent ID         unread summary for a SessionStart hook
    agent-orchestrator brief --agent ID --stop-hook
                                                Stop hook: block stopping while it's your turn
                                                or direct mail is unread
    agent-orchestrator send --to ID [--from human] [--subject S] TEXT...
    agent-orchestrator history [--limit N] [--query Q] [--workflow W]
    agent-orchestrator roster
    agent-orchestrator call TOOL [JSON-ARGS] [--agent ID]
                                                call any MCP tool from a shell; prints its JSON

  Environment: AO_DB (database file; default <project root>/.agent-orchestrator/bus.sqlite3,
  or ~/.agent-orchestrator/orchestrator.sqlite3 outside a project),
  AO_AGENT / AO_ROLE / AO_CHANNEL / AO_HARNESS (identity for `mcp`; --agent
  defaults to AO_AGENT), AO_PUSH=off to disable channel notifications."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [orchestrator.db :as db]
            [orchestrator.log :as log]
            [orchestrator.mcp :as mcp]
            [orchestrator.search :as search]
            [orchestrator.watch :as watch]
            [orchestrator.workflow :as workflow])
  (:import [java.io BufferedReader InputStreamReader]))

(defn- env [k] (not-empty (System/getenv k)))

(defn project-root
  "The nearest directory at or above the working directory holding .git or
  .agent-orchestrator, or nil outside any project."
  []
  (loop [dir (.getAbsoluteFile (java.io.File. (System/getProperty "user.dir")))]
    (cond
      (nil? dir) nil
      (or (.exists (java.io.File. dir ".git"))
          (.isDirectory (java.io.File. dir ".agent-orchestrator"))) dir
      :else (recur (.getParentFile dir)))))

(defn db-path
  "AO_DB if set; else per project, <root>/.agent-orchestrator/bus.sqlite3, so
  agents working in one repo share a log and other repos stay separate; else
  the global ~/.agent-orchestrator/orchestrator.sqlite3."
  []
  (or (env "AO_DB")
      (some-> (project-root) (java.io.File. ".agent-orchestrator/bus.sqlite3") str)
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
  that is already known doesn't re-wake the agent in a loop."
  [conn {:keys [timeout] :as opts}]
  (let [agent (agent-of conn opts)
        after (max (log/cursor conn (:id agent)) (log/max-id conn))
        events (watch/await-events conn (:id agent) after
                                   (when timeout (* 1000 (parse-long (str timeout)))))]
    (if (seq events)
      (do (binding [*out* *err*]
            (println (str "New on the agent bus for " (:id agent) ":\n\n"
                          (str/join "\n\n---\n\n" (map watch/describe events))
                          "\n\nHandle these (use the agent-orchestrator tools), then ack up to "
                          (:id (peek events)) ".")))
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

(defn- run-brief [conn {:keys [stop-hook] :as opts}]
  (let [agent (agent-of conn opts)]
    (if stop-hook
      (let [input (try (json/read-str (slurp *in*) :key-fn keyword) (catch Throwable _ {}))
            events (log/inbox conn agent 500)
            pressing (filter #(or (= "turn" (:kind %)) (= (:id agent) (:to %))) events)]
        ;; stop_hook_active: we already blocked once this stop; let it go.
        (when (and (seq pressing) (not (:stop_hook_active input)))
          (println (json/write-str {:decision "block" :reason (brief-text conn agent)}))))
      (some-> (brief-text conn agent) println))))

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
    (println (str "workflow " (:id s) " " (:state s) " turn of " (:turn_of s) ": " (:goal s)))))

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
            "call" run-call
            (do (println (:doc (meta (find-ns 'orchestrator.main)))) (System/exit (if cmd 1 0))))
        conn (db/open! (db-path))]
    (f conn opts)
    (System/exit 0)))
