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
import { appendFileSync, mkdirSync, readFileSync } from "node:fs"
import { homedir } from "node:os"
import { join } from "node:path"

// opencode doesn't put plugin stderr in its log, so keep our own.
const logDir = join(process.env.AO_HOME || join(homedir(), ".agent-orchestrator"))
function fileLog(...xs) {
  try {
    mkdirSync(logDir, { recursive: true })
    appendFileSync(join(logDir, "opencode-plugin.log"),
      new Date().toISOString() + " " + xs.map(String).join(" ") + "\n")
  } catch {}
}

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
    const log = (...xs) => fileLog(...xs)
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

    // Before any session event has been seen (e.g. right after a reload),
    // ask for the most recently updated top-level session in this directory.
    async function latestSession() {
      try {
        const res = await ctx.session.list({ directory, limit: 20 })
        const items = Array.isArray(res) ? res : res?.items ?? res?.data ?? res?.sessions ?? []
        const top = items.filter((x) => x && !x.parentID)
        const stamp = (x) => x.time?.updated ?? x.time?.created ?? x.updated ?? 0
        top.sort((a, b) => (stamp(b) > stamp(a) ? 1 : stamp(b) < stamp(a) ? -1 : 0))
        return top[0]?.id ?? null
      } catch (e) {
        log("session list failed:", e?.message ?? e)
        return null
      }
    }

    async function deliver(text) {
      if (!sessionID) {
        sessionID = await latestSession()
        if (sessionID) log("using most recent session", sessionID)
      }
      while (!sessionID && !controller.signal.aborted) {
        await sleep(2000)
        sessionID = sessionID ?? (await latestSession())
      }
      if (controller.signal.aborted) return
      log("delivering to", sessionID)
      await ctx.session.synthetic({
        sessionID,
        description: "agent-orchestrator bus",
        text,
        delivery: "queue",
      })
      log("delivered to session", sessionID)
    }

    void (async () => {
      // Start at 0, not "now": watch takes max(cursor, --after), so the first
      // run returns at once with any mail that arrived while opencode was
      // down (unacked turns included), the same set `inbox` shows. Without
      // --after, watch starts at the newest event and a pending turn would sit
      // unseen until something new arrived. Later runs pass the id the
      // previous run printed, so nothing between two runs is missed.
      let after = 0
      try {
      while (!controller.signal.aborted) {
        const args = ["watch", "--agent", agent, "--timeout", "1800", "--after", String(after)]
        log("spawn watch", args.join(" "))
        const { code, out, err } = await run(bin, args, {
          cwd: directory,
          env: { ...process.env, ...(cfg.AO_DB ? { AO_DB: cfg.AO_DB } : {}) },
        })
        log("watch exited", code, "aborted=" + controller.signal.aborted)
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
      } catch (e) {
        log("watch loop crashed:", e?.stack ?? e)
      }
      log("watch loop ended")
    })()

    log("pushing bus events for", agent, "in", directory)
    return () => {
      log("cleanup: plugin unloading")
      controller.abort()
      run.current?.kill()
    }
  },
}
