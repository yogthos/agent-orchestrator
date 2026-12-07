// agent-orchestrator push for opencode (plugin API of opencode 2.x).
//
// opencode can't receive MCP push, so this plugin does it from inside
// opencode: it runs `agent-orchestrator watch` in a loop and, when something
// arrives for this agent, adds it to the active session as a synthetic
// message (input the model reads but nobody typed), which starts a turn. With
// delivery "queue" a busy session takes it after the current turn.
//
// Install: copy to <project>/.opencode/plugins/ (or ~/.config/opencode/plugins/),
// then `opencode service restart`: plugins and MCP servers run in the
// background service, not the TUI.
// Identity: AO_AGENT in the environment, else the AO_AGENT of an
// agent-orchestrator MCP server in the project's opencode.json.
// AO_BIN overrides the binary (default: agent-orchestrator on PATH).

import { spawn } from "node:child_process"
import { readFileSync } from "node:fs"
import { join } from "node:path"

function configFor(directory) {
  for (const name of ["opencode.json", "opencode.jsonc"]) {
    try {
      const text = readFileSync(join(directory, name), "utf8").replace(/^\s*\/\/.*$/gm, "")
      const mcp = JSON.parse(text).mcp ?? {}
      const servers = mcp.servers ?? mcp
      for (const server of Object.values(servers)) {
        const env = server?.environment ?? {}
        const cmd = [].concat(server?.command ?? []).join(" ")
        if (env.AO_AGENT && cmd.includes("agent-orchestrator")) return env
      }
    } catch {}
  }
  return {}
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

function run(bin, args, opts) {
  return new Promise((resolve) => {
    const child = spawn(bin, args, opts)
    let out = ""
    let err = ""
    child.stdout.on("data", (d) => (out += d))
    child.stderr.on("data", (d) => (err += d))
    child.on("error", (e) => resolve({ code: -1, out, err: String(e) }))
    child.on("close", (code) => resolve({ code, out, err }))
    run.current = child
  })
}

export default {
  id: "agent-orchestrator",
  async setup(ctx) {
    const directory = ctx.location?.directory ?? process.cwd()
    const cfg = configFor(directory)
    const agent = process.env.AO_AGENT || cfg.AO_AGENT
    const bin = process.env.AO_BIN || "agent-orchestrator"
    const log = (...xs) => console.error("[agent-orchestrator]", ...xs)
    if (!agent) {
      log("no AO_AGENT for", directory, "- push disabled")
      return
    }

    const controller = new AbortController()
    let sessionID = null

    // The session to deliver into: the one that ran most recently.
    void (async () => {
      try {
        for await (const event of ctx.event.subscribe({
          signal: controller.signal,
          types: ["session.created", "session.execution.started", "session.execution.succeeded",
                  "session.execution.failed", "session.execution.interrupted"],
        })) {
          const id = event?.data?.sessionID ?? event?.properties?.sessionID
          if (id) sessionID = id
        }
      } catch (e) {
        if (!controller.signal.aborted) log("event subscription ended:", e)
      }
    })()

    async function deliver(text) {
      while (!sessionID && !controller.signal.aborted) await sleep(1000)
      if (controller.signal.aborted) return
      await ctx.session.synthetic({
        sessionID,
        description: "agent-orchestrator bus",
        text,
        delivery: "queue",
      })
      log("delivered to session", sessionID)
    }

    void (async () => {
      let after = null
      while (!controller.signal.aborted) {
        const args = ["watch", "--agent", agent, "--timeout", "1800"]
        if (after) args.push("--after", String(after))
        const { code, out, err } = await run(bin, args, {
          cwd: directory,
          env: { ...process.env, ...(cfg.AO_DB ? { AO_DB: cfg.AO_DB } : {}) },
        })
        if (controller.signal.aborted) break
        if (code === 2) {
          const id = parseInt(out.trim().split("\n").pop(), 10)
          if (!Number.isNaN(id)) after = id
          try {
            await deliver(err.trim())
          } catch (e) {
            log("delivery failed:", e)
          }
        } else if (code !== 0) {
          log(`watch exited ${code}: ${err.trim()}`)
          await sleep(30000)
        }
      }
    })()

    log("pushing bus events for", agent, "in", directory)
    return () => {
      controller.abort()
      run.current?.kill()
    }
  },
}
