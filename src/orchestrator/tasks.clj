;; agent-orchestrator - a coordination bus for agents in different harnesses
;; Copyright (C) 2026 Dmitri Sotnikov
;; SPDX-License-Identifier: GPL-3.0-or-later

(ns orchestrator.tasks
  "Work items with an explicit lifecycle, kept apart from mail: reading a
  message never says anything about the work it mentions (an agent-mailbox
  lesson). Assigning or changing a task appends a `task` event addressed to
  the assignee, which is what wakes them."
  (:require [clojure.string :as str]
            [orchestrator.db :as db]
            [orchestrator.log :as log]))

(def statuses #{"open" "in_progress" "review" "done" "cancelled"})

(defn get-task [conn id]
  (db/fetch-one conn ["SELECT * FROM tasks WHERE id = ?" (long id)]))

(defn- recipient
  "Who hears about a change: the assignee when someone else made it, else
  the task's creator when it wasn't them. Nobody else: a change nobody needs
  to act on is logged without waking anyone (task is a quiet kind)."
  [task actor]
  (cond
    (and (:assignee task) (not= (:assignee task) actor)) (:assignee task)
    (and (:created_by task) (not= (:created_by task) actor)) (:created_by task)))

(defn- announce! [conn agent task what]
  (log/append! conn {:channel (:channel task) :kind "task" :from (:id agent)
                     :to (recipient task (:id agent))
                     :subject (str "task #" (:id task) " " what ": " (:title task))
                     :body (:body task)
                     :workflow (:workflow_id task)
                     :data (select-keys task [:id :status :assignee :title])})
  task)

(defn create!
  [conn agent {:keys [title body assignee parent workflow]}]
  (when (str/blank? title) (throw (ex-info "a task needs a title" {:code "bad_request"})))
  (let [now (db/now)
        id (db/atomic conn
                      (fn []
                        (db/execute! conn ["INSERT INTO tasks
                                              (channel, title, body, status, assignee, created_by,
                                               parent_id, workflow_id, created_at, updated_at)
                                            VALUES (?, ?, ?, 'open', ?, ?, ?, ?, ?, ?)"
                                           (:channel agent) title body assignee (:id agent)
                                           (some-> parent long) workflow now now])
                        (db/last-insert-id conn)))]
    (announce! conn agent (get-task conn id) "created")))

(defn update!
  "Change status, assignee, title or body. Moving to in_progress while
  someone else holds it is refused unless `force`."
  [conn agent id {:keys [status assignee title body note force]}]
  (let [task (or (get-task conn id) (throw (ex-info (str "no task " id) {:code "not_found"})))]
    (when (and status (not (statuses status)))
      (throw (ex-info (str "status must be one of " (str/join ", " (sort statuses))) {:code "bad_request"})))
    (when (and (= status "in_progress") (:assignee task)
               (not= (:assignee task) (:id agent)) (not assignee) (not force))
      (throw (ex-info (str "task " id " is assigned to " (:assignee task) "; pass force to take it")
                      {:code "conflict"})))
    (let [assignee (or assignee (when (= status "in_progress") (:id agent)) (:assignee task))
          cols {"status" (or status (:status task)) "assignee" assignee
                "title" (or title (:title task)) "body" (or body (:body task))}]
      (db/execute! conn (into [(str "UPDATE tasks SET status = ?, assignee = ?, title = ?, body = ?, updated_at = ?"
                                    " WHERE id = ?")]
                              (concat (vals cols) [(db/now) (long id)])))
      (let [t (get-task conn id)]
        (announce! conn agent (cond-> t note (assoc :body note))
                   (str "-> " (:status t)))
        t))))

(defn board
  "Tasks in a channel, open work first. `status`/`assignee` filter."
  [conn {:keys [channel status assignee]}]
  (let [conds (cond-> [["1 = 1" nil]]
                channel (conj ["channel = ?" channel])
                status (conj ["status = ?" status])
                assignee (conj ["assignee = ?" assignee]))]
    (db/fetch conn (into [(str "SELECT * FROM tasks WHERE " (str/join " AND " (map first conds))
                               " ORDER BY CASE status WHEN 'in_progress' THEN 0 WHEN 'review' THEN 1"
                               " WHEN 'open' THEN 2 ELSE 3 END, id DESC LIMIT 200")]
                         (keep second conds)))))
