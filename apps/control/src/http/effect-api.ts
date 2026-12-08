import { z } from "zod";
import { uuidSchema } from "../../../../packages/connector-sdk/src/events.ts";
import type { Actor, Scope } from "../../../../packages/internal-protocol/src/identity.ts";
import type { EffectExecutionPort } from "../../../../packages/internal-protocol/src/effects.ts";
import type { EffectStore } from "../modules/effects/store.ts";
import type { EffectWork } from "../modules/effects/work.ts";
import { Problem } from "../platform/problem.ts";

type Dispatcher = EffectExecutionPort & { commitDispatch(scope: Scope, actionId: string): Promise<string | undefined> };
export interface EffectApi {
  ticket: Pick<EffectStore, "propose" | "approve" | "status"> & Dispatcher;
  notice: Dispatcher;
  work?: Pick<EffectWork, "next">;
}
interface Route {
  status: number;
  body: unknown;
}

const digest = z.string().regex(/^[0-9a-f]{64}$/);
const proposal = z.strictObject({
  outputId: uuidSchema, permissionId: uuidSchema, slot: z.string().min(1).max(160),
  expiresAt: z.iso.datetime({ offset: true }),
});

export async function routeEffect(
  api: EffectApi,
  method: string | undefined,
  path: string,
  identify: () => Actor | Promise<Actor>,
  read: () => Promise<unknown>,
): Promise<Route | undefined> {
  if (path === "/v1/actions" && method === "POST") {
    const user = await identify();
    if (user.kind !== "user") throw new Problem(403, "permission_denied", "User access is required");
    return { status: 202, body: await api.ticket.propose(user, proposal.parse(await read())) };
  }

  const action = /^\/v1\/actions\/([^/]+)(?:\/(approve))?$/.exec(path);
  if (action && ((method === "POST" && action[2]) || (method === "GET" && !action[2]))) {
    const user = await identify();
    if (user.kind !== "user") throw new Problem(403, "permission_denied", "User access is required");
    const actionId = uuidSchema.parse(action[1]);
    if (method === "GET") return { status: 200, body: await api.ticket.status(user, actionId) };
    const input = z.strictObject({ digest }).parse(await read());
    return { status: 202, body: { executionId: await api.ticket.approve(user, actionId, input.digest) } };
  }

  const execution = /^\/internal\/v1\/effects\/(ticket|notice)\/([^/]+)\/(permit|consume|observe)$/.exec(path);
  if (method === "POST" && api.work && (path === "/internal/v1/effects/ticket/next" || path === "/internal/v1/effects/notice/next")) {
    const actor = await identify();
    if (actor.kind !== "executor") throw new Problem(403, "permission_denied", "Trusted executor access is required");
    return { status: 200, body: { work: await api.work.next(actor, path.includes("/ticket/") ? "ticket" : "notice") } };
  }
  if (method !== "POST" || !execution) return;
  const actor = await identify();
  const store = execution[1] === "ticket" ? api.ticket : api.notice;
  const actionId = uuidSchema.parse(execution[2]);
  if (execution[3] === "permit") {
    if (actor.kind !== "dispatcher") throw new Problem(403, "permission_denied", "Dispatcher access is required");
    return { status: 202, body: { permitId: await store.commitDispatch(actor, actionId) ?? null } };
  }
  if (actor.kind !== "executor") throw new Problem(403, "permission_denied", "Trusted executor access is required");
  if (execution[3] === "consume") {
    const input = z.strictObject({ permitId: uuidSchema }).parse(await read());
    return { status: 202, body: { publication: await store.consume(actor, actionId, input.permitId) ?? null } };
  }
  const observation = z.strictObject({
    executionId: uuidSchema,
    id: uuidSchema,
    outcome: z.enum(["applied", "definite_none", "unknown", "not_observed"]),
    evidence: z.string().min(1).max(2000),
  }).parse(await read());
  const { executionId, ...evidence } = observation;
  await store.record(actor, actionId, executionId, evidence);
  return { status: 202, body: { id: observation.id } };
}
