import { createHarness } from "../../apps/dsh-host/src/run.ts";
import { runWorkerOnce } from "../../apps/dsh-host/src/worker.ts";
import { ScriptedModel } from "../../apps/dsh-host/test/scripted-model.ts";

const controlUrl = process.env.SUPER_AGENT_TEST_ORIGIN;
const token = process.env.SUPER_AGENT_TEST_TOKEN;
const mode = process.argv[2];
if (!controlUrl || !token || (mode !== "wait" && mode !== "resume")) throw new Error("Missing worker fixture setup");
const output = mode === "wait"
  ? { kind: "clarify", question: "Confirm the account for reconciliation.", checkpoint: { prepared: ["source-summary"] } }
  : { kind: "output", document: { month: "2026-11", account: "A", variance: 0 } };
const model = new ScriptedModel([JSON.stringify(output)]);
const harness = await createHarness({ role: "worker", provider: "fixture", model: "deterministic", maxTokens: 256 }, model);
try {
  const result = await runWorkerOnce({
    controlUrl, token, harness, replyWindowMs: 60_000, signal: AbortSignal.timeout(15_000),
  });
  if (mode === "resume" && result === "output" && !JSON.stringify(model.received[0]?.messages).includes("Account A")) {
    throw new Error("Worker did not recover the submitted answer");
  }
  console.log(JSON.stringify({ result }));
} finally {
  await harness.dispose();
}
