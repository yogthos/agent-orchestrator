// agent-orchestrator push for opencode.
//
// opencode can't receive MCP push, so this plugin does it from inside
// opencode: it runs `agent-orchestrator watch` in a loop and, when something
// arrives for this agent, injects it into the active session as a prompt, so
// the agent takes a turn without anyone typing or the model polling `wait`.
//
// Install: copy to <project>/.opencode/plugins/ (or ~/.config/opencode/plugins/).
// Identity: AO_AGENT in the environment, else the AO_AGENT of an
// agent-orchestrator MCP server in the project's opencode.json.
// AO_BIN overrides the binary (default: agent-orchestrator on PATH).

import { readFileSync } from "node:fs"
import { join } from "node:path"

function agentFromConfig(directory) {
  for (const name of ["opencode.json", "opencode.jsonc"]) {
    try {
      const text = readFileSync(join(directory, name), "utf8").replace(/^\s*\/\/.*$/gm, "")
      const mcp = JSON.parse(text).mcp ?? {}
      const servers = mcp.servers ?? mcp
      for (const server of Object.values(servers)) {
        const env = server?.environment ?? {}
        const cmd = (server?.command ?? []).join(" ")
        if (env.AO_AGENT && cmd.includes("agent-orchestrator")) return env
      }
    } catch {}
  }
  return {}
}

export const AgentOrchestratorPush = async ({ client, directory }) => {
  const cfg = agentFromConfig(directory)
  const agent = process.env.AO_AGENT || cfg.AO_AGENT
  const bin = process.env.AO_BIN || "agent-orchestrator"
  if (!agent) return {}

  const log = (level, message) =>
    client.app.log({ body: { service: "agent-orchestrator", level, message } }).catch(() => {})

  let sessionID = null
  let busy = false
  let idleWaiters = []
  let stopped = false
  let child = null
  const whenIdle = () => (busy ? new Promise((r) => idleWaiters.push(r)) : Promise.resolve())
  const sessionReady = async () => {
    while (!sessionID && !stopped) await new Promise((r) => setTimeout(r, 1000))
  }

  async function deliver(text) {
    await sessionReady()
    await whenIdle()
    if (stopped) return
    await client.session.promptAsync({
      path: { id: sessionID },
      body: { parts: [{ type: "text", text: "[agent-orchestrator] " + text }] },
    })
    await log("info", "delivered bus events to session " + sessionID)
  }

  async function loop() {
    let after = null
    while (!stopped) {
      const args = [bin, "watch", "--agent", agent, "--timeout", "1800"]
      if (after) args.push("--after", String(after))
      try {
        child = Bun.spawn(args, {
          cwd: directory,
          env: { ...process.env, ...(cfg.AO_DB ? { AO_DB: cfg.AO_DB } : {}) },
          stdout: "pipe",
          stderr: "pipe",
        })
        const [out, err, code] = await Promise.all([
          new Response(child.stdout).text(),
          new Response(child.stderr).text(),
          child.exited,
        ])
        child = null
        if (code === 2) {
          const id = parseInt(out.trim().split("\n").pop(), 10)
          if (!Number.isNaN(id)) after = id
          await deliver(err.trim())
        } else if (code !== 0 && !stopped) {
          await log("warn", `watch exited ${code}: ${err.trim()}`)
          await new Promise((r) => setTimeout(r, 30000))
        }
      } catch (e) {
        await log("error", "watch failed: " + e)
        await new Promise((r) => setTimeout(r, 30000))
      }
    }
  }

  void loop()
  await log("info", `pushing bus events for ${agent}`)

  return {
    event: async ({ event }) => {
      const props = event.properties ?? {}
      if (event.type === "session.status" && props.sessionID) {
        sessionID = props.sessionID
        busy = props.status?.type !== "idle"
      } else if (event.type === "session.idle" && props.sessionID) {
        sessionID = props.sessionID
        busy = false
      } else if (props.sessionID && !sessionID) {
        sessionID = props.sessionID
      }
      if (!busy && idleWaiters.length) {
        const waiters = idleWaiters
        idleWaiters = []
        waiters.forEach((r) => r())
      }
    },
    dispose: async () => {
      stopped = true
      child?.kill()
    },
  }
}
