/**
 * Pi extension entry point for explicit, session-owned background processes.
 *
 * The factory only registers tools and lifecycle listeners. It
 * creates no directory, process, timer, watcher or historical scan during
 * discovery: the process manager and durable outbox are initialized lazily on
 * `session_start`/first tool use, and reports/cleanup run from the matching
 * lifecycle hooks.
 *
 * Nothing here mutates the system prompt, model context, provider payloads or
 * the built-in bash tool. Notifications are custom messages sent by the
 * delivery module only at fenced idle boundaries.
 */
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { createProcessHost } from "./adapter.ts";
import { createProcessManager } from "./runtime/manager.ts";
import { createProcessToolDefinitions } from "./tools.ts";
import { registerCodemodeReceipts } from "./codemode-receipts.ts";

async function loadBundledManager() {
  return createProcessManager;
}

export default function processHostExtension(pi: ExtensionAPI): void {
  const host = createProcessHost({ pi, loadManager: loadBundledManager });

  for (const tool of createProcessToolDefinitions(host)) {
    pi.registerTool(tool);
  }

  pi.on("session_start", (event, ctx) => {
    host.sessionStart(event, ctx);
  });
  pi.on("session_shutdown", (event, ctx) => host.sessionShutdown(event, ctx));
  registerCodemodeReceipts(pi);
  // Observe run provenance/outcome without appending entries or requesting
  // continuation. Only agent_settled permits an idle dispatch.
  pi.on("before_agent_start", (event, ctx) => {
    host.beforeAgentStart(event, ctx);
  });
  pi.on("agent_before_settle", (event, ctx) => host.agentBeforeSettle(event, ctx));
  pi.on("agent_settled", (event, ctx) => host.agentSettled(event, ctx));
  pi.on("input", (event, ctx) => {
    host.input(event, ctx);
  });
  pi.on("session_tree", (event, ctx) => host.sessionTree(event, ctx));
  pi.on("session_compact", (event, ctx) => host.sessionCompact(event, ctx));
}
