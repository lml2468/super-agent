import { LlmAdapter } from "@deepseek-ai/dsh-llm";
import type { GenerateOptions, StreamChunk } from "@deepseek-ai/dsh-llm";

export class ScriptedModel extends LlmAdapter {
  readonly #outputs: string[];
  readonly received: GenerateOptions[] = [];

  constructor(outputs: string[]) {
    super();
    this.#outputs = [...outputs];
  }

  async *stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    options.signal?.throwIfAborted();
    this.received.push(options);
    const text = this.#outputs.shift();
    if (text === undefined) throw new Error("Unexpected test model call");
    yield { type: "block-start", index: 0, blockType: "text" };
    yield { type: "text-delta", index: 0, text };
    yield { type: "block-end", index: 0, block: { type: "text", text } };
    yield { type: "finish", reason: { kind: "stop" } };
  }
}
