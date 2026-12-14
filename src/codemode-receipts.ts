import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { receiptTextHash, type ProcessResult } from "./tools.ts";

// Nested results alone never imply delivery. Only the successful, persisted outer
// result with an explicit bounded footer is eligible for branch reconciliation.
export function registerCodemodeReceipts(pi: ExtensionAPI) {
  const pending = new Map<string, Map<string, {sessionId:string; runtimeId:string; line:string}>>();
  pi.on("tool_result", event => {
    if (event.parentToolCallId && ["process_inspect","process_wait","process_start"].includes(event.toolName) && !event.isError) {
      const d = event.details as ProcessResult | undefined;
      if (!d?.ok) return;
      for (const e of d.events ?? []) {
        if (e.kind !== "terminal" || !e.terminal || e.notify === "off" || e.evidence?.retired || e.evidence?.accepted) continue;
        let rows = pending.get(event.parentToolCallId);
        if (!rows) { if (pending.size >= 64) return; pending.set(event.parentToolCallId,rows=new Map()); }
        if (rows.size < 16) rows.set(e.id,{sessionId:e.owner.sessionId,runtimeId:e.owner.runtimeId,
          line:`event=${e.id} status=${e.terminal.status} exit=${e.terminal.exitCode ?? "none"} signal=${e.terminal.signal ?? "none"} reason=${e.terminal.reason}`});
      }
      return;
    }
    const rows = pending.get(event.toolCallId); pending.delete(event.toolCallId);
    if (!rows?.size || event.toolName !== "codemode" || event.parentToolCallId || event.isError || !event.content.every(p=>p.type==="text")) return;
    const body = event.content.map(p=>p.text).join("\n");
    // Pi SDK 1.8 marks failures with isError and successful spills with
    // fullOutputPath. A failed spill still has the SDK's truncation header.
    // Words in ordinary payloads (e.g. {"truncated":false}) are not flags.
    if (body.length > 16384 || !body.startsWith("Script completed\n")) return;
    if (event.details && typeof event.details === "object" && "fullOutputPath" in event.details) return;
    if (event.content.some(p => /^Warning: truncated output \(original token count: \d+\)\nTotal output lines: \d+/m.test(p.text))) return;
    const first = [...rows.values()][0];
    if ([...rows.values()].some(r=>r.runtimeId!==first.runtimeId || r.sessionId!==first.sessionId)) return;
    const text = body + "\nProcess outcomes:\n" + [...rows.values()].map(r=>r.line).join("\n");
    return {content:[{type:"text" as const,text}],details:{...(event.details && typeof event.details === "object" ? event.details : {}),processReceipt:{receiptSchema:2,sessionId:first.sessionId,runtimeId:first.runtimeId,observedEventIds:[...rows.keys()],receiptTextSha256:receiptTextHash(text)}}};
  });
  pi.on("session_shutdown",()=>{pending.clear();});
}
