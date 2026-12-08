import { readFile } from "node:fs/promises";
import { isAbsolute } from "node:path";
import { z } from "zod";
import { LlmAdapter } from "@deepseek-ai/dsh-llm";
import type { GenerateOptions, StreamChunk } from "@deepseek-ai/dsh-llm";

const output = z.object({ choices: z.array(z.object({
  finish_reason: z.literal("stop"), message: z.object({ content: z.string().min(1) }),
})).length(1) });
const responseLimit = 2 * 1024 * 1024;

async function readCompletion(response: Response) {
  const reader = response.body?.getReader();
  if (!reader) throw new Error("Model returned no body");
  const parts: Uint8Array[] = [];
  let total = 0;
  try {
    for (let item = await reader.read(); !item.done; item = await reader.read()) {
      total += item.value.byteLength;
      if (total > responseLimit) throw new Error("Model result exceeded the response limit");
      parts.push(item.value);
    }
  } finally {
    await reader.cancel();
    reader.releaseLock();
  }
  return output.parse(JSON.parse(Buffer.concat(parts).toString("utf8"))).choices[0]!.message.content;
}

export class DeepSeekAdapter extends LlmAdapter {
  readonly #endpoint: URL;
  readonly #token: () => Promise<string>;
  readonly #request: typeof fetch;

  constructor(endpoint: URL, token: () => Promise<string>, request = fetch) {
    super();
    if (endpoint.protocol !== "https:" || endpoint.username || endpoint.password || endpoint.search || endpoint.hash) {
      throw new Error("Configure an HTTPS model endpoint without embedded credentials");
    }
    this.#endpoint = endpoint;
    this.#token = token;
    this.#request = request;
  }

  async *stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    if (options.tools?.length) throw new Error("This adapter profile accepts text with no tools");
    const messages: { role: "system" | "user" | "assistant"; content: string }[] = [];
    if (options.system) messages.push({ role: "system", content: options.system });
    for (const { role, content } of options.messages) {
      if (role === "tool") throw new Error("Tool results are outside the model profile");
      const text = content.map((block) => {
        if (block.type !== "text") throw new Error("Non-text content is outside the model profile");
        return block.text;
      }).join("\n");
      messages.push({ role: role === "developer" ? "system" : role, content: text });
    }
    const response = await this.#request(this.#endpoint, {
      method: "POST", redirect: "error",
      headers: { authorization: `Bearer ${await this.#token()}`, "content-type": "application/json" },
      body: JSON.stringify({ model: options.model, messages, response_format: { type: "json_object" }, max_tokens: options.maxTokens }),
      signal: options.signal ? AbortSignal.any([options.signal, AbortSignal.timeout(15_000)]) : AbortSignal.timeout(15_000),
    });
    if (!response.ok) {
      await response.body?.cancel();
      throw new Error(`Model endpoint returned HTTP ${response.status}`);
    }
    const text = await readCompletion(response);
    yield { type: "block-start", index: 0, blockType: "text" };
    yield { type: "text-delta", index: 0, text };
    yield { type: "block-end", index: 0, block: { type: "text", text } };
    yield { type: "finish", reason: { kind: "stop" } };
  }
}

export function createAdapter() {
  const keyPath = process.env.SUPER_AGENT_MODEL_KEY_FILE;
  if (!keyPath || !isAbsolute(keyPath)) throw new Error("Configure an absolute model credential path");
  const url = new URL(process.env.SUPER_AGENT_MODEL_ENDPOINT ?? "https://api.deepseek.com/v1/chat/completions");
  return new DeepSeekAdapter(url, async () => {
    const key = (await readFile(keyPath, "utf8")).trim();
    if (!key || key.length > 4096 || /\s/.test(key)) throw new Error("Invalid model credential");
    return key;
  });
}
