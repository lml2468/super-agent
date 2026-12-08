import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import { LlmAdapter } from "@deepseek-ai/dsh-llm";
import type { GenerateOptions, StreamChunk } from "@deepseek-ai/dsh-llm";
import { createHarness } from "../src/run.ts";
import { DeepSeekAdapter } from "../src/deepseek-adapter.ts";

class FixtureModel extends LlmAdapter {
  calls = 0;

  async *stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    options.signal?.throwIfAborted();
    this.calls++;
    assert.equal(options.provider, "fixture");
    assert.deepEqual(options.tools ?? [], []);
    const last = options.messages.at(-1);
    assert.equal(last?.role, "user");
    yield { type: "block-start", index: 0, blockType: "text" };
    yield { type: "text-delta", index: 0, text: "Prepared" };
    yield { type: "block-end", index: 0, block: { type: "text", text: "Prepared" } };
    yield { type: "finish", reason: { kind: "stop" } };
  }
}

test("the real DSH loop emits a committed input and response with no tools installed", async () => {
  const model = new FixtureModel();
  const harness = await createHarness({ role: "worker", provider: "fixture", model: "deterministic", maxTokens: 64 }, model);
  try {
    const inputId = randomUUID();
    const sessionId = randomUUID();
    const result = await harness.run({ prompt: "Prepare the report", inputId, sessionId });
    assert.equal(result.inputId, inputId);
    assert.equal(result.sessionId, sessionId);
    assert.equal(result.text, "Prepared");
    assert.ok(result.checkpointOffset > 2);
    assert.equal(model.calls, 1);
  } finally {
    await harness.dispose();
  }
});

test("the DeepSeek HTTP adapter sends a bounded JSON request through the real DSH route", async () => {
  const document = '{"kind":"output","document":{"result":"fixture"}}';
  const adapter = new DeepSeekAdapter(new URL("https://provider.example.test/v1/chat/completions"), async () => "fixture-model-token", async (url, init) => {
    assert.equal(String(url), "https://provider.example.test/v1/chat/completions");
    assert.equal(init?.redirect, "error");
    assert.equal(new Headers(init?.headers).get("authorization"), "Bearer fixture-model-token");
    const request = JSON.parse(String(init?.body));
    assert.equal(request.model, "fixture-chat");
    assert.equal(request.max_tokens, 128);
    assert.deepEqual(request.response_format, { type: "json_object" });
    assert.equal(request.messages[0].role, "system");
    assert.equal(request.messages.at(-1).content, "Prepare a result as JSON");
    return Response.json({ choices: [{ finish_reason: "stop", message: { content: document } }] });
  });
  const harness = await createHarness({ role: "worker", provider: "deepseek", model: "fixture-chat", maxTokens: 128 }, adapter);
  try {
    const result = await harness.run({ inputId: randomUUID(), sessionId: randomUUID(), prompt: "Prepare a result as JSON" });
    assert.equal(result.text, document);
  } finally {
    await harness.dispose();
  }
});
