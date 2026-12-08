import { readFile } from "node:fs/promises";
import { isAbsolute } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { pathToFileURL } from "node:url";
import { z } from "zod";
import type { LlmAdapter } from "@deepseek-ai/dsh-llm";
import { createHarness } from "./run.ts";
import { runRouterOnce } from "./router.ts";
import { runWorkerOnce } from "./worker.ts";
import { createAdapter } from "./deepseek-adapter.ts";

const profile = z.strictObject({
  role: z.enum(["router", "worker"]), provider: z.string().min(1), model: z.string().min(1),
  maxTokens: z.coerce.number().int().min(16).max(64_000),
}).parse({
  role: process.env.SUPER_AGENT_DSH_ROLE, provider: process.env.SUPER_AGENT_DSH_PROVIDER,
  model: process.env.SUPER_AGENT_DSH_MODEL, maxTokens: process.env.SUPER_AGENT_DSH_MAX_TOKENS ?? "2048",
});
const controlUrl = z.url({ protocol: /^https?$/ }).parse(process.env.SUPER_AGENT_CONTROL_URL);
const credentialPath = process.env.SUPER_AGENT_CONTROL_TOKEN_FILE;
const adapterPath = process.env.SUPER_AGENT_DSH_ADAPTER_PATH;
if (!credentialPath || !isAbsolute(credentialPath) || (adapterPath && !isAbsolute(adapterPath))) {
  throw new Error("Configure an absolute control credential path and an absolute path for any custom model adapter");
}
const adapterModule = adapterPath
  ? await import(pathToFileURL(adapterPath).href) as { createAdapter?: () => Promise<LlmAdapter> | LlmAdapter }
  : { createAdapter };
if (!adapterModule.createAdapter) throw new Error("The trusted model module must export createAdapter");
const harness = await createHarness(profile, await adapterModule.createAdapter());
const replyWindowMs = z.coerce.number().int().min(1000).max(30 * 86_400_000).parse(process.env.SUPER_AGENT_REPLY_WINDOW_MS ?? "86400000");
const stop = new AbortController();
for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, () => stop.abort());
const once = process.argv.includes("--once");
try {
  while (!stop.signal.aborted) {
    try {
      const token = (await readFile(credentialPath, "utf8")).trim();
      if (!token || token.length > 8192) throw new Error("Invalid control token");
      const options = { controlUrl, token, harness, signal: AbortSignal.any([stop.signal, AbortSignal.timeout(25_000)]) };
      const result = profile.role === "router" ? await runRouterOnce(options) : await runWorkerOnce({ ...options, replyWindowMs });
      if (once) { console.log(JSON.stringify({ result })); break; }
      if (result && result !== "idle") continue;
    } catch (error) {
      if (stop.signal.aborted) break;
      if (once) throw error;
      console.error(`DSH ${profile.role} iteration failed`, error instanceof Error ? error.name : "unknown");
    }
    await sleep(500, undefined, { signal: stop.signal }).catch((error: unknown) => {
      if (!stop.signal.aborted) throw error;
    });
  }
} finally {
  await harness.dispose();
}
