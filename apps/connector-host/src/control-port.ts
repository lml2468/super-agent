import { z } from "zod";
import { jsonSchema, uuidSchema } from "../../../packages/connector-sdk/src/events.ts";
import type { EffectExecutionPort } from "../../../packages/internal-protocol/src/effects.ts";
import type { ExecutorIdentity } from "../../../packages/internal-protocol/src/effects.ts";
import { publishOnce, reconcilePublication } from "./publish.ts";
import type { TrustedPublisher } from "./publish.ts";
import type { FileEffectEvidence } from "./evidence.ts";

const publicationSchema = z.strictObject({
  actionId: uuidSchema,
  executionId: uuidSchema,
  operationKey: z.string().regex(/^[0-9a-f]{64}$/),
  capability: z.strictObject({ connectorId: uuidSchema, capability: z.string(), version: z.number().int(), target: z.string() }),
  document: jsonSchema,
  retry: z.discriminatedUnion("kind", [
    z.strictObject({ kind: z.literal("provider_idempotency"), providerNotAfter: z.iso.datetime() }),
    z.strictObject({ kind: z.literal("provider_fence"), providerNotAfter: z.iso.datetime(), providerFence: z.string().min(1) }),
  ]).optional(),
}).nullable();

const workSchema = z.strictObject({ work: z.discriminatedUnion("kind", [
  z.strictObject({ kind: z.literal("send"), actionId: uuidSchema, permitId: uuidSchema }),
  z.strictObject({ kind: z.literal("lookup"), actionId: uuidSchema, executionId: uuidSchema }),
]).nullable() });

type Options = { origin: string; token: string; kind: "ticket" | "notice"; signal?: AbortSignal };

async function call(options: Options, path: string, body?: unknown): Promise<unknown> {
  const response = await fetch(new URL(`/internal/v1/effects/${options.kind}/${path}`, options.origin), {
    method: "POST", redirect: "error",
    headers: { authorization: `Bearer ${options.token}`, "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    signal: options.signal ?? AbortSignal.timeout(10_000),
  });
  if (!response.ok) throw new Error(`Effect control returned HTTP ${response.status}`);
  return response.json();
}

export function controlEffectPort(options: Options): EffectExecutionPort {
  return {
    async consume(identity, id, permitId) {
      const envelope = z.strictObject({ publication: publicationSchema }).parse(await call(options, `${encodeURIComponent(id)}/consume`, { permitId }));
      if (!envelope.publication) return;
      if (envelope.publication.actionId !== id || envelope.publication.capability.connectorId !== identity.connectorId) {
        throw new Error("Effect control returned the wrong authorized publication");
      }
      const { retry, ...data } = envelope.publication;
      return retry ? { ...data, retry } : data;
    },
    async record(_identity, id, executionId, evidence) {
      await call(options, `${encodeURIComponent(id)}/observe`, { executionId, ...evidence });
    },
  };
}

export async function runExecutorOnce(options: Options, identity: ExecutorIdentity, publisher: TrustedPublisher, evidence: FileEffectEvidence) {
  const { work } = workSchema.parse(await call(options, "next"));
  if (!work) return "idle";
  const port = controlEffectPort(options);
  if (work.kind === "send") {
    return await publishOnce(port, identity, publisher, work.actionId, work.permitId, (actor, publication) => evidence.preserve(actor, publication))
      ? "processed" : "idle";
  }
  await reconcilePublication(port, identity, publisher, work.actionId, work.executionId);
  return "looked_up";
}
