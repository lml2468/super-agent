import { z } from "zod";
import { uuidSchema } from "../../../../packages/connector-sdk/src/events.ts";
import { connectorManifestSchema, schemaVersion, typeKey } from "../../../../packages/connector-sdk/src/manifest.ts";
import { streamKeySchema } from "../../../../packages/connector-sdk/src/polling.ts";
import type { Actor, Scope } from "../../../../packages/internal-protocol/src/identity.ts";
import { newRuleSchema } from "../modules/routing/rules.ts";
import type { NewRule } from "../modules/routing/rules.ts";
import type { Schedules } from "../modules/schedules/store.ts";
import type { IngressStore } from "../modules/ingress/store.ts";
import type { PollStore } from "../modules/ingress/poll-store.ts";
import type { EffectStore } from "../modules/effects/store.ts";
import type { createNoticeGrant } from "../modules/attention/notices.ts";
import { Problem } from "../platform/problem.ts";

export interface AdminApi {
  ingress: Pick<IngressStore, "register">;
  poll: Pick<PollStore, "register" | "reset">;
  schedules: Pick<Schedules, "delegate">;
  effects?: Pick<EffectStore, "allow" | "revoke">;
  createRule(scope: Scope, input: NewRule): Promise<string>;
  noticeGrant?(scope: Scope, input: Parameters<typeof createNoticeGrant>[2]): Promise<string>;
  status?(scope: Scope): Promise<unknown>;
}

const expiration = z.iso.datetime({ offset: true });

export async function routeAdmin(api: AdminApi, method: string | undefined, path: string, identity: () => Promise<Actor>, body: () => Promise<unknown>) {
  const base = "/v1/admin";
  const actor = await identity();
  if (actor.kind !== "admin") throw new Problem(403, "permission_denied", "Scoped administrator access is required");
  if (method === "GET" && path === `${base}/runtime` && api.status) {
    return { status: 200, body: await api.status(actor) };
  }
  const connector = /^\/v1\/admin\/connectors\/([^/]+)$/.exec(path);
  if (method === "PUT" && connector) {
    const id = uuidSchema.parse(connector[1]);
    const input = z.strictObject({ name: z.string().trim().min(1).max(200), manifest: connectorManifestSchema }).parse(await body());
    await api.ingress.register(actor, id, input.name, input.manifest);
    return { status: 202, body: { id } };
  }
  if (method !== "POST") return;
  const stream = /^\/v1\/admin\/connectors\/([^/]+)\/streams(\/reset)?$/.exec(path);
  if (stream) {
    const id = uuidSchema.parse(stream[1]);
    const input = z.strictObject({ stream: streamKeySchema }).parse(await body());
    if (stream[2]) await api.poll.reset(actor, id, input.stream);
    else await api.poll.register(actor, id, input.stream);
    return { status: 202, body: { id, stream: input.stream } };
  }
  if (path === `${base}/rules`) {
    return { status: 201, body: { id: await api.createRule(actor, newRuleSchema.parse(await body())) } };
  }
  if (path === `${base}/delegations`) {
    const input = z.strictObject({
      ownerId: uuidSchema, sourceId: uuidSchema, eventType: typeKey,
      maximum: z.number().int().positive().max(100_000), expiresAt: expiration,
    }).parse(await body());
    return { status: 201, body: { id: await api.schedules.delegate(actor, input) } };
  }
  if (path === `${base}/notice-grants` && api.noticeGrant) {
    const input = z.strictObject({ ruleId: uuidSchema, permissionId: uuidSchema, remaining: z.number().int().positive().max(100_000), expiresAt: expiration })
      .parse(await body());
    return { status: 201, body: { id: await api.noticeGrant(actor, input) } };
  }
  if (path === `${base}/effect-permissions` && api.effects) {
    const input = z.strictObject({ connectorId: uuidSchema, capability: typeKey, version: schemaVersion,
      target: z.string().min(1).refine((target) => Buffer.byteLength(target) <= 255),
    }).parse(await body());
    return { status: 201, body: { id: await api.effects.allow(actor, input) } };
  }
  const revoke = /^\/v1\/admin\/effect-permissions\/([^/]+)\/revoke$/.exec(path);
  if (revoke && api.effects) {
    const id = uuidSchema.parse(revoke[1]);
    await api.effects.revoke(actor, id);
    return { status: 202, body: { id } };
  }
}
