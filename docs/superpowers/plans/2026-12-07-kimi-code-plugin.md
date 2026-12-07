# Kimi Code Plugin Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build, install, and verify a Kimi Code plugin that joins the agent-orchestrator bus as `kimi-impl` and handles pending work at session lifecycle boundaries.

**Architecture:** A Kimi plugin manifest declares the existing stdio MCP server and two lifecycle hooks. A small POSIX-shell wrapper adapts the existing `brief` command to Kimi's `SessionStart` and `Stop` contracts; idle delivery uses the MCP `wait` tool rather than unsupported background injection.

**Tech Stack:** Kimi Code plugin JSON manifest, POSIX shell, Markdown, existing `agent-orchestrator` native binary.

**Spec:** `docs/superpowers/specs/2026-12-07-kimi-code-plugin-design.md`

## Global Constraints

- Default identity is exactly `AO_AGENT=kimi-impl`, `AO_ROLE=implementer`, `AO_HARNESS=kimi-code`.
- Require Kimi Code 2.9.0 or newer for structured SessionStart context and `stop_hook_active`.
- Do not modify the orchestrator binary or existing harness plugins.
- Do not add a helper-runtime dependency or claim true idle-session push.
- Require `agent-orchestrator` on `PATH`; reload or start a new session after installation.
- Do not commit changes unless the user explicitly asks.

## Review Focus

- A missing or not-yet-joined agent must not surface a hook error; test the quiet `brief` path in Task 1.
- Pending direct mail must block the first `Stop`, while `stop_hook_active=true` must allow it; test both in Task 1.
- Hook stdin must reach `brief --stop-hook` intact; test with realistic Kimi JSON in Task 1.
- Shell output containing spaces and newlines must remain intact; assert the pending brief text on stderr in Task 1.
- The installed managed copy, not only the source directory, must validate and connect; inspect diagnostics and exercise `bus` in Task 2.

---

### Task 1: Kimi Plugin and Lifecycle Adapter

**Files:**
- Create: `harness/kimi/kimi.plugin.json`
- Create: `harness/kimi/bin/ao-hook`
- Create: `harness/kimi/SYSTEM.md`

**Interfaces:**
- Consumes: `agent-orchestrator brief --agent ID` and `agent-orchestrator brief --agent ID --stop-hook`.
- Produces: `ao-hook brief|stop`; `brief` writes `hookSpecificOutput.additionalContext` JSON to stdout and exits 0, while `stop` reads Kimi hook JSON from stdin and exits 2 with a readable brief on stderr only when a block is requested.

- [ ] **Step 1: Write the failing hook check**

Create a temporary shell check outside the repository that sets `AO_DB` to a temporary database, joins `kimi-impl` by running the MCP command with stdin closed, sends direct mail from `tester`, and asserts:

```sh
# Before mail: brief is empty and Stop exits 0.
# After mail: brief names kimi-impl and Stop exits 2 with the brief on stderr.
printf '%s' '{"stop_hook_active":false}' | harness/kimi/bin/ao-hook stop
test "$?" -eq 2
printf '%s' '{"stop_hook_active":true}' | harness/kimi/bin/ao-hook stop
test "$?" -eq 0
```

- [ ] **Step 2: Run the check to verify it fails**

Run the temporary check. Expected: failure because `harness/kimi/bin/ao-hook` does not exist.

- [ ] **Step 3: Implement the manifest and hook wrapper**

Declare `name: agent-orchestrator`, `version: 0.1.0`, the `bus` MCP command `agent-orchestrator mcp` with the exact identity environment, `systemPromptPath: ./SYSTEM.md`, and `SessionStart`/`Stop` rules invoking `./bin/ao-hook brief` and `./bin/ao-hook stop`.

Implement only the two hook modes. Preserve stdin for the stop command, convert its Claude-style nonempty JSON decision into stderr plus exit 2, and otherwise exit 0. Keep the pre-join path quiet.

- [ ] **Step 4: Add the agent instructions**

In `SYSTEM.md`, identify the agent as `kimi-impl`, tell it to read and acknowledge bus events, and direct it to call `wait` when it has no other work and is waiting for another agent.

- [ ] **Step 5: Run focused validation**

Run the temporary hook check, `sh -n harness/kimi/bin/ao-hook`, and parse `kimi.plugin.json` with the available JSON parser. Expected: all checks pass, including the no-mail and `stop_hook_active` cases.

### Task 2: Documentation, Installation, and End-to-End Verification

**Files:**
- Modify: `README.md`
- Verify: `harness/kimi/kimi.plugin.json`
- Verify: `harness/kimi/bin/ao-hook`

**Interfaces:**
- Consumes: the plugin and hook interface produced by Task 1.
- Produces: a per-user Kimi Code managed plugin named `agent-orchestrator` with an enabled `bus` MCP server.

- [ ] **Step 1: Document Kimi Code setup and limitations**

Add a README section with `/plugins install <absolute-path>/harness/kimi`, activation through `/reload` or `/new`, the default identity, the binary requirement, and the distinction between lifecycle/`wait` delivery and true idle push.

- [ ] **Step 2: Run the project's standard checks**

Run `jolt test` and inspect `git diff --check`. Expected: existing tests pass and no whitespace errors are reported.

- [ ] **Step 3: Install through Kimi Code's local-plugin flow**

Install the absolute `harness/kimi` path with Kimi Code's plugin manager. Reinstall rather than manually editing the managed copy if any source correction is needed.

- [ ] **Step 4: Verify installation and real bus connectivity**

Inspect `/plugins info agent-orchestrator` for a valid enabled manifest, reload or open a fresh session, confirm `bus` connects, and exercise a real read-only bus call such as `roster`. Expected: no plugin diagnostics, the MCP tools are visible, and the response comes from the configured orchestrator database.

- [ ] **Step 5: Inspect the final workspace**

Run `git status --short` and remove only temporary artifacts created by these tasks. Report changed files, verification results, and any activation step still required from the user.
