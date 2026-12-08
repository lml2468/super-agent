import { readFile } from "node:fs/promises";
import { isAbsolute } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { pathToFileURL } from "node:url";
import { z } from "zod";
import { uuidSchema } from "../../../packages/connector-sdk/src/events.ts";
import { runExecutorOnce } from "./control-port.ts";
import type { TrustedPublisher } from "./publish.ts";
import { FileEffectEvidence } from "./evidence.ts";

const identity = z.strictObject({ tenantId: uuidSchema, workspaceId: uuidSchema, connectorId: uuidSchema })
  .parse(JSON.parse(process.env.SUPER_AGENT_EXECUTOR_SCOPE ?? "null"));
const origin = z.url({ protocol: /^https?$/ }).parse(process.env.SUPER_AGENT_CONTROL_URL);
const tokenPath = process.env.SUPER_AGENT_CONTROL_TOKEN_FILE;
const publisherPath = process.env.SUPER_AGENT_PUBLISHER_PATH;
const evidencePath = process.env.SUPER_AGENT_EFFECT_EVIDENCE_DIR;
if (!tokenPath || !publisherPath || !evidencePath || ![tokenPath, publisherPath, evidencePath].every(isAbsolute)) {
  throw new Error("Configure absolute paths for the control token, trusted publisher and independent execution evidence");
}
const module = await import(pathToFileURL(publisherPath).href) as {
  createPublisher?: () => TrustedPublisher | Promise<TrustedPublisher>;
};
if (!module.createPublisher) throw new Error("The trusted provider module must export createPublisher");
const publisher = await module.createPublisher();
const evidence = new FileEffectEvidence(evidencePath);
const stop = new AbortController();
for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, () => stop.abort());
const once = process.argv.includes("--once");
while (!stop.signal.aborted) {
  let progressed = false;
  for (const kind of ["notice", "ticket"] as const) {
    if (stop.signal.aborted) break;
    try {
      const token = (await readFile(tokenPath, "utf8")).trim();
      if (!token || token.length > 8192) throw new Error("Invalid executor token");
      const result = await runExecutorOnce({
        origin, token, kind, signal: AbortSignal.any([stop.signal, AbortSignal.timeout(20_000)]),
      }, identity, publisher, evidence);
      if (once) console.log(JSON.stringify({ kind, result }));
      if (result !== "idle") progressed = true;
    } catch (error) {
      if (stop.signal.aborted) break;
      if (once) throw error;
      console.error(`Trusted executor ${kind} iteration failed`, error instanceof Error ? error.name : "unknown");
    }
  }
  if (once) break;
  if (!progressed) await sleep(400, undefined, { signal: stop.signal }).catch((error: unknown) => {
    if (!stop.signal.aborted) throw error;
  });
}
