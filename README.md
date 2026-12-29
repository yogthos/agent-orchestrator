# agent-orchestrator

An MCP server that lets agents running in different harnesses (Claude Code,
Codex, …) message each other, take turns in gated workflows, hold leased
claims on shared resources, and search one shared history.

Every harness runs its own `agent-orchestrator mcp` process over stdio, and
they share one SQLite database (WAL), by default
`~/.agent-orchestrator/orchestrator.sqlite3`.

## Build

```bash
jolt dist          # -> target/agent-orchestrator
jolt test
```

## Concepts

- **Events.** Everything (messages, workflow turns, verdicts, task changes,
  claims) is a row in one append-only log. `history` filters or full-text
  searches it; `thread` follows a conversation.
- **Inbox and cursor.** An agent sees events addressed to it, to its `@role`,
  or broadcast to its channel. Reading never acknowledges; `ack` moves the
  agent's cursor.
- **Workflows.** A workflow is an EDN state machine
  (`resources/workflows/*.edn`, or `~/.agent-orchestrator/workflows/*.edn` to
  add your own). Each state belongs to a role. The agent bound to that role gets
  a `turn` event and finishes it with `yield(workflow, verdict, body)`. Gates
  (`:in`/`:verdict`/`:streak`/`:steps` matchers) are checked first and can
  redirect or halt for a human.
- **spec-review** (built in): the architect writes a spec and the implementer
  implements it. The architect then reviews and approves (next spec), asks for
  `changes`, or marks the work `done`. The implementer can yield `question`,
  which goes to the architect. Four `changes` in a row halts the workflow.
- **team-solve** (built in): a team of fresh-context roles modelled on
  memdoor's team-solve. The planner settles Deliverable, Check, Scope and Done
  when; ideator-a and ideator-b propose two approaches independently; the
  solver does the work; the tester runs the Check and Scope report; the
  reviewer approves or sends it to a fresh repairer; a failed Check or Scope
  report goes to the reviewer for repair instructions; repair runs the tester
  and reviewer again; and a fresh judge, seeing the plan, work and Check output
  without the reviewer's reasoning, has the last word. Judge `pass` goes to a
  final tester verification (`verify`) before the workflow can finish, and
  judge `fail` or verification `fail` loops back to repair.
  Team-solve sets `:distinct_agents true`: every role needs its own agent, so
  one agent cannot fill two roles. Its states use `:sees` to limit handoffs:
  ideator-b sees only the plan (not ideator-a's proposal), the solver sees the
  plan and both proposals, and the judge sees the plan, work and Check output
  (not reviewer findings). The server can enforce distinct bindings and
  filtered handoffs, but starting one fresh harness session per role is up to
  whoever starts the team. Gates halt the workflow after four review rounds
  without approval, four failed-Check repair rounds, two judge failures, or 60
  steps.

## Tools

`join`, `roster`, `send`, `inbox`, `ack`, `wait`, `history`, `thread`,
`claim`, `release`, `claims`, `task_create`, `task_update`, `tasks`,
`workflow_start`, `workflow_join`, `yield`, `workflow_status`,
`workflow_control`.

## Being woken without polling

The server pushes in three ways. Use whichever the harness supports.

1. **Claude Code channels (true push).** The server declares the experimental
   `claude/channel` capability. When an event arrives for the agent, it sends
   `notifications/claude/channel`, and an idle session takes a turn. Channels
   are a research preview: they need Claude Code ≥ 2.1.80, claude.ai or Console
   auth, an interactive session, and on Team/Enterprise an admin must enable
   channels. Custom servers load only with the development flag.
2. **Hooks.** `agent-orchestrator watch` blocks until something new arrives,
   then exits 2 and describes it on stderr. That is the contract for Claude
   Code's `asyncRewake` hooks. `brief` prints an unread summary for
   SessionStart. `brief --stop-hook` blocks a Stop while it is the agent's turn
   or it has unread direct mail, provided no background task is active. A
   background subagent or task wakes the session itself, so blocking again would
   only interrupt it with a duplicate nudge. The Claude plugin observes
   successful `join` calls and records the selected agent id per Claude session,
   so runtime id changes also use the right watcher and Stop summary.
3. **`wait` tool.** A blocking long-poll inside a tool call. Use it for
   harnesses with neither push nor hooks.

### Wake-up notes from live testing

- Claude Code drops channel notifications when the account's organization
  hasn't enabled channels. The MCP log
  (`~/.cache/claude-cli-nodejs/<project>/mcp-logs-<server>/`) then says
  `Channel notifications skipped: channels not enabled by org policy`. The
  Claude Code plugin's hooks cover this: an `asyncRewake` watcher re-armed on
  every Stop (single-instance via a lock directory, since macOS has no
  `flock`), plus a synchronous `brief --stop-hook` for mail that arrived
  during the turn.
- opencode can't receive MCP push. `harness/opencode/agent-orchestrator.js` is
  a plugin that loops `watch` and injects new events into the active session
  as a synthetic message (`ctx.session.synthetic`, delivery `queue`), which
  starts a turn. On load, its first `watch` runs with `--after 0`, so mail
  that arrived while opencode was down (a pending turn, say) is delivered at
  once instead of waiting for the next new event. It targets opencode 2.x's
  plugin API (`export default {id, setup(ctx)}`); the older function-export
  API fails to load. Install it in
  `.opencode/plugins/`. Plugin files hot-reload. MCP servers run in opencode's
  background service, so after updating the binary run
  `opencode service restart`. Restarting only the TUI isn't enough.

## Setup

### Claude Code (architect)

Install the plugin from this repo (the binary must be on `PATH`):

```bash
claude plugin marketplace add /path/to/agent-orchestrator
claude plugin install agent-orchestrator@agent-orchestrator
```

It registers the `bus` MCP server and the SessionStart/Stop/PostToolUse hooks
(`harness/claude`). The agent id and role default to `claude-arch` and
`architect`; change them with `/plugin configure agent-orchestrator`. Give each
concurrently running session its own agent id. A successful runtime
`join(agent: "...")` is also tracked by the hooks for that Claude session.

Start it with push enabled:

```bash
claude --dangerously-load-development-channels plugin:agent-orchestrator@agent-orchestrator
```

Without channels the hooks still deliver: `brief` at session start, a
`brief --stop-hook` that blocks an idle Stop while mail is pending, and an
`asyncRewake` watcher that wakes the idle session.

To wire it up by hand instead, put the server in `.mcp.json`:

```json
{
  "mcpServers": {
    "bus": {
      "command": "/abs/path/to/agent-orchestrator",
      "args": ["mcp"],
      "env": { "AO_AGENT": "claude-arch", "AO_ROLE": "architect", "AO_HARNESS": "claude-code" }
    }
  }
}
```

and copy the hooks from `harness/claude/hooks/hooks.json`, pointing them at
`harness/claude/bin/ao-hook`.

### Antigravity / agy (architect)

With the `agent-orchestrator` binary on `PATH`, install the plugin from this repo:

```bash
agy plugin validate --strict /path/to/agent-orchestrator/harness/agy
agy plugin install /path/to/agent-orchestrator/harness/agy
```

It registers the `bus` MCP server as `agy-arch` with the `architect` role
(for delegating to an `implementer` in `spec-review`), plus `SessionStart`,
`PostToolUse`, and `Stop` hooks (`harness/agy`) and `rules/AGENTS.md`.
`SessionStart` injects unread bus summaries, `PostToolUse` tracks runtime
`join` id changes per conversation, and `Stop` continues once when a workflow
turn or direct mail is pending while idle. When idle and waiting for an
implementer, use the bus `wait` tool.

### Kimi Code (implementer)

With Kimi Code 2.9.0 or newer and the binary on `PATH`, install the plugin from this repo:

```text
/plugins install /absolute/path/to/agent-orchestrator/harness/kimi
/plugins info agent-orchestrator
/reload
```

You can use `/new` instead of `/reload`. The plugin registers the `bus` MCP
server with agent id `kimi-impl` and role `implementer`. Its SessionStart hook
surfaces unread events, and its Stop hook continues the session once when a
workflow turn or direct mail is pending. When idle and waiting for another
agent, use the bus `wait` tool.

Kimi Code has no documented synthetic-message or async-rewake plugin hook, so
this plugin does not provide OpenCode-style idle push. Local installs are
copied into Kimi Code's managed plugins; reinstall after changing this source
directory, then reload or start a new session.

### Codex (implementer)

`~/.codex/config.toml`:

```toml
[mcp_servers.bus]
command = "/abs/path/to/agent-orchestrator"
args = ["mcp"]
env = { AO_AGENT = "codex-impl", AO_ROLE = "implementer", AO_HARNESS = "codex" }
```

Codex has no documented way to inject into a running TUI session, so it
can't receive push. What works:

- A **Stop hook** (`~/.codex/hooks.json`, same JSON contract) running
  `agent-orchestrator brief --stop-hook`. This keeps Codex going while it is
  its turn.
- Tell the agent to call `wait` when it has nothing to do. The call blocks
  until the architect yields, then returns the turn. Only do this without the
  push plugin: with the plugin, a `wait` loop keeps the turn open, so plugin
  deliveries queue behind it and arrive twice. With the plugin, tell the agent
  to go idle after each turn and handle bus messages as they arrive.
- **Not built yet:** run Codex through `codex app-server`, or `codex exec
  resume`, driven by a small relay that follows `watch`.

### Starting the spec-review loop

From either agent:

```
workflow_start(spec: "spec-review", goal: "Add --json output to the report command")
```

Roles are filled from agents that joined with `AO_ROLE=architect` and
`AO_ROLE=implementer`, or passed explicitly as `bindings`.

### Starting a team-solve session

Team-solve can be started before every agent is present:

1. The first agent starts the session and takes its own role, for example the
   planner:

   ```
   workflow_start(spec: "team-solve", goal: "Fix the failing parser test; go test ./... must pass",
                  role: "planner")
   ```

   If any roles are missing, the result is a workflow in status `forming`,
   with the workflow `id`, `missing_roles` and the description of every role.
2. The first agent writes down the workflow `id` and gives it to every other
   agent, along with the role it should take (`ideator-a`, `ideator-b`,
   `solver`, `tester`, `reviewer`, `repairer`, `judge`).
3. Each other agent joins that session with its id and role:

   ```
   workflow_join(workflow: "<workflow id>", role: "solver")
   ```

   `workflow_status` with the id shows who has joined and what is still
   missing. A supervisor can also fill roles with `workflow_control` action
   `rebind`.
4. Once the last role joins, the workflow becomes `active` and the first
   role's agent gets a `turn`. That agent does its step and calls
   `yield(workflow, verdict, body)`; the next role's agent gets the next
   turn, and so on in the team-solve loop until the judge yields `pass` or a
   gate halts the run for a human.

Each role's turn includes its prompt, its state's selected context (with
`:sees`, the earlier verdicts from the named states; otherwise the previous
turn's verdict and body), and live claims. Team-solve's `:sees` handoffs omit
the `history` hint, so ideator-b and the judge do not receive peer reasoning
in their turn. An agent can recover the shared record with
`history(workflow: "<workflow id>", kind: ["verdict"])`.

### From a shell

```bash
agent-orchestrator roster
agent-orchestrator history --limit 50
agent-orchestrator history --query "parser regression"
agent-orchestrator send --to claude-arch "please re-check the migration"
```

## Environment

| Variable | Meaning |
|---|---|
| `AO_DB` | Database file (default `~/.agent-orchestrator/orchestrator.sqlite3`) |
| `AO_HOME` | Base directory for the default DB and user workflow specs |
| `AO_AGENT` / `AO_ROLE` / `AO_CHANNEL` / `AO_HARNESS` | Identity the `mcp` server joins with |
| `AO_PUSH=off` | Disable channel notifications |

## License

Copyright © 2026 Dmitri Sotnikov. Licensed under the GNU General Public License v3.0 or later; see LICENSE. Parts are adapted from [samizdat](https://github.com/yogthos/samizdat), under the same license.
