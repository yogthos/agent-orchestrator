# agent-orchestrator: design sketch

> **Status (2026-12-06).** Steps 1–4 below are built, minus `ask`/`answer`,
> which `send` + `reply_to` + `wait` cover for now. Decisions: stdio + one
> shared SQLite file through jolt-lang/db, and data-only gate matchers (no SCI).
> Push goes through Claude Code's `claude/channel` notifications from a watcher
> thread. Other processes' writes are detected with `PRAGMA data_version`. The
> gate format that shipped is in `resources/workflows/spec-review.edn`; it
> differs a little from the sketch below. See README.md for setup.

A Jolt MCP server that lets agents in different harnesses (Claude Code, Codex, etc.)
message each other, wake each other, take turns under a workflow, and share one
queryable history.

The machinery comes from samizdat (journal, messages, tasks, FTS search, events bus,
approval await, the team-solve `decide` pattern). The tool surface and its guardrails
come from agent-mailbox, which tried a lot of things in production.

## Principles (mostly agent-mailbox lessons)

1. **One append-only event log is the source of truth.** Messages, claims, turn
   handoffs, workflow transitions and notes are all rows in `events`. Other tables are
   indexes or derived state. This gives us samizdat's queryable session log for free.
2. **Seen, acknowledged and done are separate things.** Reading never changes state.
   Each agent has a cursor (high-water mark) per channel. Work items have their own
   status. agent-mailbox churned on this for three releases.
3. **Ordinary mail never starts work.** Only an explicit turn or task assignment means
   "act now". Wakes are capped and deduplicated, and never one process per message.
   This comes from agent-mailbox's 353-message storm.
4. **Every automated edge needs a cap, dedup and an audit row.** That covers
   per-sender rate folding, `request_id` idempotency, a limit on workflow and handoff
   chain depth, and echo-loop freezing.
5. **Errors come back as MCP `isError` results with a stable code.** A
   success-shaped error dict reads as success to the model.

## Topology

```
 Claude Code ──stdio──> agent-orchestrator (proc A) ─┐
 Codex       ──stdio──> agent-orchestrator (proc B) ─┼──> ~/.agent-orchestrator/<project>.sqlite3  (WAL)
 other       ──http───> agent-orchestrator serve    ─┘
```

- **Default: one stdio process per harness, sharing a SQLite file.** This works in
  every harness with no daemon to babysit, as agent-mailbox v0.7 did. Cross-process
  wake-ups come from polling the cursor (`SELECT max(id)` is cheap). The in-process
  events bus wakes waiters within the same process.
- **Optional `serve` mode:** one ring-chez Streamable HTTP + SSE process for real push
  and remote agents. The code is lifted from samizdat's `server.clj` `refusal`
  (loopback plus bearer token) and `api/stream.clj` `pump!`.
- Identity is set per harness in its MCP config through env vars: `AO_AGENT=codex-1`,
  `AO_PROJECT=myrepo`, and optionally `AO_ROLE=reviewer`. It can be overridden by
  `join`. Trust is local, with optional token binding later.

## Schema (new migrations, adapted from samizdat)

```sql
agents   (id PK, project, harness, role, description, joined_at, last_seen)
events   (id INTEGER PK AUTOINCREMENT, project, channel, thread_id, kind,
          from_agent, to_agent /*NULL = broadcast*/, body, data /*JSON*/,
          request_id, created_at)              -- idx(project,channel,id), idx(to_agent,id)
          -- UNIQUE(project, from_agent, request_id)  idempotent sends
events_fts (FTS5 porter over body + data text; lazy catch-up like logsearch.clj)
cursors  (agent, project, channel, last_seen_id)   -- replaces read_at, so broadcasts work
claims   (resource PK, project, holder, task_id, expires_at, data)  -- leased locks
tasks    (id, project, title, body, status, assignee, parent_id, created_by,
          workflow_id, created_at, updated_at)  -- from store/tasks.clj
workflows(id, project, channel, spec /*EDN name*/, state, bindings /*role->agent*/,
          ledger /*JSON*/, round, status, depth, created_at)
```

Kinds of `events.kind`: `message`, `note`, `turn`, `verdict`, `claim`, `release`,
`task`, `workflow`, `ask`, `answer`, `system`.

## Tools (about 14, shaped after agent-mailbox v0.7 with v0.8 semantics)

| Tool | Purpose |
|---|---|
| `join(agent?, role?, description?)` | Register or refresh presence. Returns the roster and the agent's cursor. |
| `roster()` | Agents, roles, last_seen and current workflow turns. |
| `send(to, body, subject?, thread?, reply_to?, kind?, request_id?)` | `to` is an agent, a role (`@reviewer`), a list, or `all`. |
| `inbox(limit?)` | Events addressed to me (or broadcast) after my cursor. Read-only. |
| `ack(up_to_id)` | Advance my cursor explicitly. |
| `wait(timeout_s ≤ 60, kinds?, thread?)` | Long-poll. Returns as soon as something is addressed to me, or `{timeout:true}`. |
| `history(query?, thread?, kind?, from?, since_id?, before?, limit?)` | Shared log. FTS when `query` is given, cursor paging otherwise. |
| `thread(id)` | Whole thread, oldest first. |
| `claim(resource, ttl_s, note?)` / `release(resource)` / `claims()` | Leased advisory locks (files, tasks, "the build"). First writer wins (samizdat `tasks/claim!`), with lease expiry from `mycelium.queue`. |
| `task_create / task_update / tasks` | Work items with an explicit lifecycle, separate from mail. |
| `ask(to, question, deadline_s)` → id; `answer(id, body)` | Question with a deadline, from samizdat `approval.clj` but persisted. A human can answer through the CLI. |
| `workflow_start(spec, bindings, goal)` / `workflow_status(id)` / `yield(workflow, verdict, body)` | Gated turn-taking (below). |

## Gated workflows (team-solve, generalised)

samizdat's real role selector is the manifest FSM plus the pure
`team_solve/decide` over a ledger. Its `gates.edn`/`arbiter` are LLM steering nudges
and aren't needed here. External agents act asynchronously, so maestro's
run-handlers-in-process model is a poor fit. Instead, a workflow is a **reducer over
events**:

```clojure
;; resources/workflows/team-solve.edn
{:roles  #{:planner :worker :tester :reviewer}
 :start  :plan
 :states {:plan   {:role :planner  :on {:done :work}}
          :work   {:role :worker   :on {:done :test}}
          :test   {:role :tester   :on {:pass :review :fail :work}}
          :review {:role :reviewer :on {:approve :end :reject :work :stuck :unstick}}
          :unstick {:role :planner :on {:done :work}}}
 :limits {:max-rounds 6 :stall-rounds 2 :max-depth 4}
 :gates  [ ;; evaluated in order before :on, first match wins (decide-style)
          {:when {:round-at-least :max-rounds} :go :review :why "budget"}
          {:when {:same-verdict-repeated :stall-rounds} :go :unstick :why "stalled"}]}
```

- `(step workflow event) -> {:workflow' :emit [turn-event ...]}` is pure, which makes
  it trivial to test and replay from the log.
- When the current role's agent calls `yield(verdict)`, the server appends a `verdict`
  event, runs `step`, persists the new state and appends a `turn` event addressed to the
  next role's agent. That agent's `wait` or `inbox` wakes on it.
- Gate predicates are a small data matcher (`{:round-at-least k}` and similar), plus an
  escape hatch of registered Clojure fns. There is no SCI or core.logic.
- Roles bind to agents at `workflow_start`, or by whoever `join`ed with that role.
- `drain-directives` from samizdat becomes: a human or supervisor `send`s
  kind `directive` (retask, stop, finish), and `step` applies it first.

## Waking agents that aren't calling us

A stdio MCP server can't push into an idle session, so there are three tiers:

0. **Polling.** The agent calls `inbox` or `wait` itself. Skill text tells it to.
1. **Hooks.** The CLI `agent-orchestrator brief --agent X` prints a small,
   byte-budgeted summary (counts, titles, "your turn in workflow W"). Claude Code's
   SessionStart/Stop hooks and Codex's notify hook can run it. A Stop hook that blocks
   when it's your turn keeps an active Claude session working its turn.
2. **Resident waker** (later, optional). It follows the cursor watermark, ignores
   historical mail on cold start, applies a cooldown and an hourly cap, and runs a
   user-supplied wake command (such as `codex exec ...`) with a two-phase claim. It
   never starts one process per message.

The tier 1 wording about Claude Code and Codex hooks still has to be checked against
current harness docs before it's relied on. The same goes for any MCP server-push
features (channels, notifications).

## Extraction map from samizdat

| samizdat | becomes | cuts |
|---|---|---|
| `store/db.clj` | `ao.db` | doltera, the big migrations ns, schema-drift |
| `store/journal.clj` (`emit!`, `events-since`, `notes`, `last-event-id`) | `ao.log` | gates, session, flow requires; turn/artifact/plan writers |
| `store/messages.clj` | folded into `ao.log` (messages are events) | `read_at`, which becomes cursors |
| `store/logsearch.clj` + `knowledge/fts-query` | `ao.search` | llm.message, lexicon |
| `store/tasks.clj` (`claim!`, `release!`, `board`) | `ao.tasks`, `ao.claims` | `flow/receive!`; add leases |
| `events.clj` | `ao.bus` | ebb `batches`, tracer |
| `approval.clj` core | `ao.ask` (persisted) | policy, classifier, gates, learned |
| `api/stream.clj` `pump!`, `engine/waits.clj` | `ao.wait` | |
| `acp/.../main.clj` + `mcp/transport.clj` | `ao.mcp` (stdio JSON-RPC) | `api.client` |
| `cells/team_solve.clj` `decide` | inspiration for `ao.workflow/step` | all LLM cells |

Deps: `jolt-lang/db`, `org.clojure/data.json`, `jolt-lang/time`, and `tools.logging`
(stderr only, since stdout is the protocol). `ring-chez-adapter` + `ruuter` are only
needed for `serve`.

## Suggested build order

1. db + migrations + log + stdio MCP skeleton (`join`, `send`, `inbox`, `ack`,
   `history`, `thread`)
2. `wait` (bus + cursor poll), FTS search, `brief` CLI, and a skill file
3. claims with leases, tasks, ask/answer
4. workflow reducer + team-solve spec + `yield`
5. guardrails (rate folding, echo freeze, depth caps) and the optional HTTP `serve`
