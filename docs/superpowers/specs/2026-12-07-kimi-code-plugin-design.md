# Kimi Code harness plugin design

## Intent

Add a Kimi Code counterpart to the existing Claude Code and OpenCode harness plugins and install it locally. It should connect Kimi Code to the shared agent-orchestrator bus as `kimi-impl` with the `implementer` role, so it can participate in workflows with the existing `claude-arch` architect.

## Goals

- Package the `bus` MCP server in a Kimi Code plugin under `harness/kimi`.
- Show pending bus work when a session starts or resumes.
- Continue a turn once when a workflow turn or unread direct mail would otherwise let the session stop.
- Tell the agent to use the bus `wait` tool when it is idle and waiting for another agent.
- Document installation and the delivery limitations, and install the plugin for the current user.

## Non-goals and anti-goals

- No OpenCode-style synthetic-message injection or Claude-style `asyncRewake`: Kimi Code's documented plugin hooks do not provide either capability.
- No background watcher that cannot deliver its output into the session.
- No changes to the orchestrator binary or the other harness plugins.
- No dependency on `jq`, Python, Node.js, or another helper runtime for hook output handling.

## Constraints

- The `agent-orchestrator` binary must be on `PATH`, as for the Claude plugin.
- Kimi Code 2.9.0 or newer is required for structured `SessionStart` context and the `stop_hook_active` guard. Plugin hooks run from the plugin root and support `SessionStart` and blocking `Stop` hooks.
- Kimi Code ignores a repeated `Stop` block when `stop_hook_active` is true; the existing `brief --stop-hook` command already implements that guard.
- Local plugin installations are per-user and copied into Kimi Code's managed plugin directory. Reinstall after source changes, then reload or start a new session.

## Approaches

1. **Lifecycle hooks — selected.** Declare the MCP server, add `SessionStart` and `Stop` hooks, and contribute a short system prompt for `wait`-based idle delivery. This provides the closest match to the Claude plugin within Kimi Code's documented API.
2. **MCP only.** Declare only `bus` and rely on explicit `inbox`/`wait` calls. Smaller, but pending work receives no lifecycle nudge.

An OpenCode-style watcher was rejected because Kimi Code's observation-only hooks cannot inject a message into an idle session.

## Implementation

- `harness/kimi/kimi.plugin.json` declares plugin metadata, the `bus` stdio MCP server, lifecycle hooks, and `SYSTEM.md`.
- The MCP environment fixes `AO_AGENT=kimi-impl`, `AO_ROLE=implementer`, and `AO_HARNESS=kimi-code`.
- `harness/kimi/bin/ao-hook` defaults to the same agent id. Its `brief` mode wraps the existing unread summary in `hookSpecificOutput.additionalContext` JSON at session start, using POSIX `awk` to escape it. Its `stop` mode passes Kimi's hook JSON to `brief --stop-hook`; when that command requests a block, the wrapper emits the human-readable brief on stderr and exits 2, matching Kimi's hook contract.
- `harness/kimi/SYSTEM.md` explains the bus identity and instructs the agent to handle incoming bus events, acknowledge processed events, and call `wait` when it has no other work.
- The README gains a Kimi Code setup section with `/plugins install <absolute-path>/harness/kimi`, `/plugins info agent-orchestrator`, and `/reload` or `/new` activation instructions.

## Verification

- Validate the manifest as JSON and check the hook script with `sh -n`.
- Exercise `brief` and `stop` against a temporary orchestrator database, including the no-mail, pending-direct-mail, and `stop_hook_active` cases.
- Install through Kimi Code's local-plugin installation flow and inspect the installed plugin diagnostics.
- Start or reload a session and confirm that the `bus` MCP server connects and its tools are available.

## Builder discretion

Use small POSIX-shell wrappers and match the existing Claude plugin's quiet behavior before the agent has joined. Keep documentation concise and do not change unrelated project behavior.
