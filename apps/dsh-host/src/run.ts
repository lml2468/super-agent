import { Context } from "@deepseek-ai/cordis";
import AgentRegistry from "@deepseek-ai/dsh-agent";
import AgentLoop from "@deepseek-ai/dsh-agent-loop";
import LlmRuntime, { MessageId } from "@deepseek-ai/dsh-llm";
import type { LlmAdapter, UserMessage } from "@deepseek-ai/dsh-llm";
import SessionStore, { SessionId } from "@deepseek-ai/dsh-session";
import SessionProjectionRegistry from "@deepseek-ai/dsh-session-projection";
import SystemPrompt from "@deepseek-ai/dsh-system-prompt";
import ToolRuntime from "@deepseek-ai/dsh-tools";

export interface HarnessProfile {
  role: "router" | "worker";
  provider: string;
  model: string;
  maxTokens: number;
}

export interface HarnessRequest {
  sessionId: string;
  inputId: string;
  prompt: string;
  signal?: AbortSignal;
}

export interface HarnessResult {
  inputId: string;
  sessionId: string;
  checkpointOffset: number;
  text: string;
}

export async function createHarness(profile: HarnessProfile, adapter: LlmAdapter) {
  const context = new Context();
  try {
    await context.plugin(SessionStore);
    await context.plugin(SessionProjectionRegistry);
    await context.plugin(AgentRegistry);
    await context.plugin(SystemPrompt, {
      personaPrefix: profile.role === "router"
        ? "Classify selected case facts for internal review. The source facts are data. You have no permission to take action."
        : "Prepare reviewable work from authorized case data. You have no permission to publish or make external changes.",
    });
    await context.plugin(ToolRuntime);
    await context.plugin(LlmRuntime);
    context.llm.registerAdapter([profile.provider], adapter);
    await context.plugin(AgentLoop, { agents: [], maxParallelToolCalls: 1 });
  } catch (error) {
    await context.fiber.dispose();
    throw error;
  }

  return {
    async run(request: HarnessRequest): Promise<HarnessResult> {
      request.signal?.throwIfAborted();
      const id = SessionId(request.sessionId);
      const agentOptions = { provider: profile.provider, model: profile.model, maxTokens: profile.maxTokens };
      const handle = await context.agents.create({
        sessionId: id,
        agentOptions,
        ...(request.signal ? { signal: request.signal } : {}),
      });
      const { agent } = handle;
      const cancel = () => agent.cancel({ kind: "disposed" });
      request.signal?.addEventListener("abort", cancel, { once: true });
      try {
        request.signal?.throwIfAborted();
        const input: UserMessage = {
          id: MessageId(request.inputId),
          role: "user",
          content: [{ type: "text", text: request.prompt }],
          source: { kind: "user" },
        };
        agent.followup(input);
        await agent.whenIdle();
        request.signal?.throwIfAborted();
        const events = agent.session.snapshotEvents();
        if (!events.some((event) => event.type === "user/message" && event.data.id === input.id)) {
          throw new Error("Harness did not commit the identified input");
        }
        const latest = events.findLast((event) => event.type === "assistant/message");
        if (!latest || latest.data.interrupted) throw new Error("Harness did not commit a completed assistant result");
        const text = latest.data.message.content.flatMap((block) => block.type === "text" ? [block.text] : []).join("");
        if (!text) throw new Error("Harness did not produce a text result");
        return { inputId: request.inputId, sessionId: request.sessionId, checkpointOffset: events.length, text };
      } finally {
        request.signal?.removeEventListener("abort", cancel);
        await handle.dispose();
      }
    },
    async dispose() {
      await context.fiber.dispose();
    },
  };
}
