import { createServer } from "node:http";
import type { IncomingMessage, ServerResponse } from "node:http";
import { z, ZodError } from "zod";
import { jsonSchema, sourceEventSchema, uuidSchema } from "../../../../packages/connector-sdk/src/events.ts";
import { pollBatchSchema, streamKeySchema } from "../../../../packages/connector-sdk/src/polling.ts";
import type { Actor } from "../../../../packages/internal-protocol/src/identity.ts";
import type { TicketRuntime } from "../modules/execution/runtime.ts";
import { scheduleSpecSchema } from "../modules/schedules/store.ts";
import type { Schedules } from "../modules/schedules/store.ts";
import type { PreferenceEdit } from "../modules/memory/preferences.ts";
import type { IngressStore } from "../modules/ingress/store.ts";
import type { PollStore } from "../modules/ingress/poll-store.ts";
import type { Identify } from "./local-identity.ts";
import { Problem } from "../platform/problem.ts";
import { routeEffect } from "./effect-api.ts";
import type { EffectApi } from "./effect-api.ts";
import { sequence, streamTicket } from "./ticket-stream.ts";
import type { ReadTimeline } from "./ticket-stream.ts";
import { briefSchema, checkSchema } from "../modules/attention/briefs.ts";
import type { Briefs } from "../modules/attention/briefs.ts";
import { feedbackSchema, replaySchema } from "../modules/evaluation/store.ts";
import type { EvaluationStore } from "../modules/evaluation/store.ts";
import { assessmentSchema, projectionSchema, semanticType } from "../../../../packages/internal-protocol/src/assessment.ts";
import type { AssessmentStore } from "../modules/routing/assessment.ts";
import type { RecoveryAccess, RecoveryDirection } from "../platform/recovery/access.ts";
import { routeAdmin } from "./admin-api.ts";
import type { AdminApi } from "./admin-api.ts";

const bodyLimit = 256 * 1024;
const artifactLimit = 4 * 1024 * 1024;
const revision = z.string().regex(/^[1-9][0-9]{0,19}$/);
const attemptSchema = z.strictObject({ ticketId: uuidSchema, turnId: uuidSchema, attemptId: uuidSchema, epoch: revision });
const waitSchema = z.strictObject({
  id: uuidSchema,
  prompt: z.string().min(1).max(1000),
  deadlineAt: z.iso.datetime({ offset: true }),
  checkpoint: jsonSchema,
  actionId: uuidSchema.optional(),
});
const replySchema = z.strictObject({
  commandId: uuidSchema,
  expectedRevision: revision,
  answer: z.string().min(1).max(16_384),
});
const verifySchema = z.strictObject({
  verificationId: uuidSchema,
  digest: z.string().regex(/^[0-9a-f]{64}$/),
  verdict: z.enum(["accepted", "needs_revision"]),
  evidence: z.string().min(1).max(16_384),
});

async function readJson(request: IncomingMessage, maxBytes = bodyLimit): Promise<unknown> {
  if (request.headers["content-type"]?.split(";")[0]?.trim() !== "application/json") {
    throw new Problem(415, "unsupported_type", "Expected application/json");
  }
  const chunks: Buffer[] = [];
  let received = 0;
  for await (const raw of request.iterator({ destroyOnReturn: false })) {
    const chunk = Buffer.isBuffer(raw) ? raw : Buffer.from(raw);
    received += chunk.length;
    if (received > maxBytes) {
      request.resume();
      throw new Problem(413, "body_too_large", "Event exceeds the request limit");
    }
    chunks.push(chunk);
  }
  try {
    const value: unknown = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    const nodes = [{ value, depth: 0 }];
    while (nodes.length) {
      const node = nodes.pop()!;
      if (node.depth > 64) throw new Problem(422, "body_too_deep", "JSON nesting limit exceeded");
      if (node.value && typeof node.value === "object") {
        for (const item of Object.values(node.value)) nodes.push({ value: item, depth: node.depth + 1 });
      }
    }
    return value;
  } catch (error) {
    if (error instanceof Problem) throw error;
    throw new Problem(400, "invalid_json", "Invalid JSON");
  }
}

function json(response: ServerResponse, status: number, payload: unknown) {
  response.writeHead(status, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" });
  response.end(JSON.stringify(payload));
}

function requiredDirection(method: string | undefined, path: string): RecoveryDirection | undefined {
  if (path.endsWith("/disconnect") || path.endsWith("/stop") || path.endsWith("/revoke")
      || (method === "DELETE" && /\/preferences\/|\/semantic\//.test(path))) return;
  if (path.startsWith("/v1/ingress/")) return "ingress";
  if (path === "/v1/schedules") return "schedule";
  if (path.startsWith("/internal/v1/effects/")) return /\/(observe|next)$/.test(path) ? "reconcile" : "dispatch";
  if (method === "GET" || path === "/v1/replays") return "read";
  return "prepare";
}

export function controlServer(options: {
  ingress: Pick<IngressStore, "accept"> & Partial<Pick<IngressStore, "disconnect">>;
  poll?: Pick<PollStore, "acquire" | "acceptBatch">;
  briefs?: Pick<Briefs, "freeze" | "read" | "recordCoverage">;
  evaluation?: Pick<EvaluationStore, "feedback" | "replay">;
  assessments?: Pick<AssessmentStore, "configure" | "claim" | "complete">;
  admin?: AdminApi;
  recovery?: RecoveryAccess;
  effects?: EffectApi;
  identify: Identify;
  ready(): Promise<void>;
  inbox?(user: Extract<Actor, { kind: "user" }>): Promise<unknown[]>;
  runtime?: Pick<TicketRuntime, "claim" | "readAttemptContext" | "yieldForReply" | "answer" | "submitOutput" | "verifyOutput">
    & Partial<Pick<TicketRuntime, "stageArtifact" | "downloadArtifact" | "readOutput">>;
  tickets?: {
    control: TicketRuntime["control"];
    read(user: Extract<Actor, { kind: "user" }>, id: string): Promise<unknown>;
    timeline: ReadTimeline;
  };
  schedules?: Pick<Schedules, "create" | "stop">;
  memory?: {
    set(user: Extract<Actor, { kind: "user" }>, key: string, input: PreferenceEdit): Promise<string>;
    forget(user: Extract<Actor, { kind: "user" }>, key: string, expectedRevision: string): Promise<string>;
  };
}) {
  return createServer(async (request, response) => {
    try {
      const url = new URL(request.url ?? "/", "http://local");
      const path = url.pathname;
      const identify = async () => {
        const actor = await options.identify(request.headers);
        const direction = requiredDirection(request.method, path);
        if (direction && options.recovery) await options.recovery(actor, direction);
        return actor;
      };
      if (options.admin && path.startsWith("/v1/admin/")) {
        const result = await routeAdmin(options.admin, request.method, path, identify, () => readJson(request));
        if (result) { json(response, result.status, result.body); return; }
      }
      if (options.effects) {
        const result = await routeEffect(options.effects, request.method, path,
          identify, () => readJson(request));
        if (result) {
          json(response, result.status, result.body);
          return;
        }
      }
      if (request.method === "GET" && path === "/health") {
        await options.ready();
        json(response, 200, { status: "ready" });
        return;
      }
      const disconnect = /^\/v1\/connectors\/([^/]+)\/disconnect$/.exec(path);
      if (request.method === "POST" && disconnect && options.ingress.disconnect) {
        const admin = await identify();
        if (admin.kind !== "admin") throw new Problem(403, "permission_denied", "Scoped administrator access is required");
        const id = uuidSchema.parse(disconnect[1]);
        json(response, 202, { id, revision: await options.ingress.disconnect(admin, id) });
        return;
      }
      const projection = /^\/v1\/connectors\/([^/]+)\/semantic\/([^/]+)$/.exec(path);
      if (options.assessments && projection && (request.method === "PUT" || request.method === "DELETE")) {
        const admin = await identify();
        if (admin.kind !== "admin") throw new Problem(403, "permission_denied", "Scoped administrator access is required");
        const connectorId = uuidSchema.parse(projection[1]);
        const type = semanticType.parse(projection[2]);
        const input = request.method === "PUT" ? projectionSchema.parse(await readJson(request)) : undefined;
        await options.assessments.configure(admin, connectorId, type, Boolean(input), input);
        json(response, 202, { connectorId, type });
        return;
      }
      if (request.method === "POST" && options.assessments
          && (path === "/internal/v1/assessments/claim" || path === "/internal/v1/assessments/complete")) {
        const router = await identify();
        if (router.kind !== "router") throw new Problem(403, "permission_denied", "Router access is required");
        if (path === "/internal/v1/assessments/claim") {
          json(response, 200, { claim: await options.assessments.claim(router) });
        } else {
          const input = z.strictObject({ eventId: uuidSchema, claimId: uuidSchema, assessment: assessmentSchema }).parse(await readJson(request));
          await options.assessments.complete(router, input.eventId, input.claimId, input.assessment);
          json(response, 202, { eventId: input.eventId });
        }
        return;
      }
      const ingress = /^\/v1\/ingress\/([^/]+)(?:\/(poll-lease|poll-batch|coverage))?$/.exec(path);
      if (request.method === "POST" && ingress) {
        const principal = await identify();
        const id = uuidSchema.parse(ingress[1]);
        if (principal.kind !== "connector" || principal.connectorId !== id) {
          throw new Problem(404, "connector_not_found", "Connector not found");
        }
        const body = await readJson(request);
        if ((ingress[2] === "poll-lease" || ingress[2] === "poll-batch") && !options.poll) {
          throw new Problem(404, "not_found", "Route not found");
        }
        let receipt: unknown;
        if (ingress[2] === "poll-lease") {
          const input = z.strictObject({ stream: streamKeySchema }).parse(body);
          receipt = await options.poll!.acquire(principal, id, input.stream);
        } else if (ingress[2] === "poll-batch") {
          receipt = await options.poll!.acceptBatch(principal, id, pollBatchSchema.parse(body));
        } else if (ingress[2] === "coverage") {
          if (!options.briefs) throw new Problem(404, "not_found", "Route not found");
          const check = checkSchema.parse(body);
          await options.briefs.recordCoverage(principal, check);
          receipt = { checkId: check.checkId };
        } else {
          receipt = await options.ingress.accept(principal, id, sourceEventSchema.parse(body));
        }
        json(response, 202, receipt);
        return;
      }
      if (request.method === "GET" && path === "/v1/inbox" && options.inbox) {
        const principal = await identify();
        if (principal.kind !== "user") throw new Problem(403, "permission_denied", "User access is required");
        json(response, 200, { items: await options.inbox(principal) });
        return;
      }
      if (request.method === "POST" && options.evaluation && (path === "/v1/feedback" || path === "/v1/replays")) {
        const actor = await identify();
        if (path === "/v1/feedback") {
          if (actor.kind !== "user") throw new Problem(403, "permission_denied", "User access is required");
          const input = feedbackSchema.parse(await readJson(request));
          await options.evaluation.feedback(actor, input);
          json(response, 202, { commandId: input.commandId });
        } else {
          if (actor.kind !== "admin") throw new Problem(403, "permission_denied", "Scoped administrator access is required");
          json(response, 201, await options.evaluation.replay(actor, replaySchema.parse(await readJson(request))));
        }
        return;
      }
      const brief = /^\/v1\/briefs\/([^/]+)$/.exec(path);
      if (options.briefs && ((request.method === "POST" && path === "/v1/briefs") || (request.method === "GET" && brief))) {
        const user = await identify();
        if (user.kind !== "user") throw new Problem(403, "permission_denied", "User access is required");
        if (brief) json(response, 200, await options.briefs.read(user, uuidSchema.parse(brief[1])));
        else json(response, 202, { id: await options.briefs.freeze(user, briefSchema.parse(await readJson(request))) });
        return;
      }
      const ticketPath = /^\/v1\/tickets\/([^/]+)(?:\/(events|commands))?$/.exec(path);
      const tickets = options.tickets;
      if (ticketPath && tickets) {
        const id = uuidSchema.parse(ticketPath[1]);
        const user = async () => {
          const actor = await identify();
          if (actor.kind !== "user") throw new Problem(403, "permission_denied", "User access is required");
          return actor;
        };
        if (request.method === "GET" && !ticketPath[2]) {
          json(response, 200, await tickets.read(await user(), id));
          return;
        }
        if (request.method === "GET" && ticketPath[2] === "events") {
          if (request.headers.accept?.includes("text/event-stream")) {
            await streamTicket(request, response, id, user, tickets.timeline);
          } else {
            const after = sequence(id, url.searchParams.get("after"));
            json(response, 200, { items: await tickets.timeline(await user(), id, after) });
          }
          return;
        }
        if (request.method === "POST" && ticketPath[2] === "commands") {
          const identity = await user();
          const common = { commandId: uuidSchema, expectedRevision: revision };
          const parsed = z.discriminatedUnion("action", [
            z.strictObject({ ...common, action: z.literal("stop_ticket") }),
            z.strictObject({ ...common, action: z.enum(["pause", "resume", "cancel"]), turnId: uuidSchema }),
          ]).parse(await readJson(request));
          json(response, 202, { id, revision: await tickets.control(identity, { ...parsed, ticketId: id }) });
          return;
        }
      }
      const preference = /^\/v1\/preferences\/([a-z][a-z0-9._-]{0,126})$/.exec(path);
      if (preference?.[1] && options.memory && (request.method === "PUT" || request.method === "DELETE")) {
        const actor = await identify();
        if (actor.kind !== "user") throw new Problem(403, "permission_denied", "User access is required");
        const body = await readJson(request);
        const key = preference[1];
        const current = request.method === "PUT"
          ? await options.memory.set(actor, key, z.strictObject({
              expectedRevision: z.string().regex(/^(0|[1-9][0-9]{0,19})$/), value: jsonSchema, sourceId: uuidSchema.optional(),
            }).parse(body))
          : await options.memory.forget(actor, key, z.strictObject({ expectedRevision: revision }).parse(body).expectedRevision);
        json(response, 202, { key, revision: current });
        return;
      }
      if (request.method === "POST" && path === "/v1/schedules" && options.schedules) {
        const actor = await identify();
        if (actor.kind !== "user") throw new Problem(403, "permission_denied", "User access is required");
        const input = z.strictObject({
          delegationId: uuidSchema, slot: z.string().min(1).max(160), spec: scheduleSpecSchema,
        }).parse(await readJson(request));
        const id = await options.schedules.create(actor, input.delegationId, input.slot, input.spec);
        json(response, 202, { id });
        return;
      }
      const stop = /^\/v1\/schedules\/([^/]+)\/stop$/.exec(path);
      if (request.method === "POST" && stop && options.schedules) {
        const actor = await identify();
        if (actor.kind !== "user") throw new Problem(403, "permission_denied", "User access is required");
        const id = uuidSchema.parse(stop[1]);
        const command = z.strictObject({ expectedRevision: revision }).parse(await readJson(request));
        await options.schedules.stop(actor, id, command.expectedRevision);
        json(response, 202, { id });
        return;
      }
      const reply = /^\/v1\/response-requests\/([^/]+)\/reply$/.exec(path);
      if (request.method === "POST" && reply && options.runtime) {
        const principal = await identify();
        if (principal.kind !== "user") throw new Problem(403, "permission_denied", "User access is required");
        const id = uuidSchema.parse(reply[1]);
        const command = replySchema.parse(await readJson(request));
        await options.runtime.answer(principal, id, command.commandId, command.expectedRevision, command.answer);
        json(response, 202, { id });
        return;
      }
      const verification = /^\/v1\/outputs\/([^/]+)\/verification$/.exec(path);
      if (request.method === "POST" && verification && options.runtime) {
        const user = await identify();
        if (user.kind !== "user") throw new Problem(403, "permission_denied", "User access is required");
        const id = uuidSchema.parse(verification[1]);
        const command = verifySchema.parse(await readJson(request));
        await options.runtime.verifyOutput(user, id, command.verificationId, command.digest, command.verdict, command.evidence);
        json(response, 202, { id });
        return;
      }
      const output = /^\/v1\/outputs\/([^/]+)$/.exec(path);
      if (request.method === "GET" && output && options.runtime?.readOutput) {
        const user = await identify();
        if (user.kind !== "user") throw new Problem(403, "permission_denied", "User access is required");
        json(response, 200, await options.runtime.readOutput(user, uuidSchema.parse(output[1])));
        return;
      }
      const artifactDownload = /^\/v1\/outputs\/([^/]+)\/artifacts\/([^/]+)$/.exec(path);
      if (request.method === "GET" && artifactDownload && options.runtime?.downloadArtifact) {
        const user = await identify();
        if (user.kind !== "user") throw new Problem(403, "permission_denied", "User access is required");
        const content = await options.runtime.downloadArtifact(user, uuidSchema.parse(artifactDownload[1]), uuidSchema.parse(artifactDownload[2]));
        response.writeHead(200, {
          "content-type": "application/octet-stream", "content-length": content.byteLength,
          "content-disposition": "attachment", "cache-control": "no-store", "x-content-type-options": "nosniff",
        });
        response.end(content);
        return;
      }
      if (request.method === "POST" && path === "/internal/v1/turns/artifacts" && options.runtime?.stageArtifact) {
        const worker = await identify();
        if (worker.kind !== "worker") throw new Problem(403, "permission_denied", "Worker access is required");
        const input = z.strictObject({ attempt: attemptSchema, artifactId: uuidSchema, base64: z.base64() })
          .parse(await readJson(request, Math.ceil(artifactLimit / 3) * 4 + 4096));
        const bytes = Buffer.from(input.base64, "base64");
        if (bytes.byteLength > artifactLimit) throw new Problem(413, "artifact_too_large", "Artifact exceeds the upload limit");
        json(response, 202, await options.runtime.stageArtifact(worker, { ...input.attempt, workerId: worker.id }, input.artifactId, bytes));
        return;
      }
      if (request.method === "POST" && options.runtime
          && ["/internal/v1/turns/claim", "/internal/v1/turns/context", "/internal/v1/turns/wait",
            "/internal/v1/turns/output"].includes(path)) {
        const principal = await identify();
        if (principal.kind !== "worker") throw new Problem(403, "permission_denied", "Worker access is required");
        if (path === "/internal/v1/turns/claim") {
          const lease = await options.runtime.claim(principal, principal.id);
          json(response, 200, { lease: lease ?? null });
        } else if (path === "/internal/v1/turns/context") {
          const attempt = attemptSchema.parse(await readJson(request));
          json(response, 200, await options.runtime.readAttemptContext(principal, { ...attempt, workerId: principal.id }));
        } else if (path === "/internal/v1/turns/wait") {
          const input = z.strictObject({ attempt: attemptSchema, wait: waitSchema }).parse(await readJson(request));
          await options.runtime.yieldForReply(principal, { ...input.attempt, workerId: principal.id }, input.wait);
          json(response, 202, { id: input.wait.id });
        } else {
          const input = z.strictObject({
            attempt: attemptSchema, outputId: uuidSchema, document: jsonSchema, artifactIds: z.array(uuidSchema).max(16).optional(),
          }).parse(await readJson(request));
          await options.runtime.submitOutput(principal, { ...input.attempt, workerId: principal.id }, input.outputId, input.document, input.artifactIds);
          json(response, 202, { id: input.outputId });
        }
        return;
      }
      throw new Problem(404, "not_found", "Route not found");
    } catch (error) {
      if (error instanceof Problem) json(response, error.status, { code: error.code, message: error.message });
      else if (error instanceof ZodError) json(response, 422, { code: "invalid_request", message: "Invalid request" });
      else {
        console.error("Control request failed", error instanceof Error ? error.name : "unknown");
        json(response, 503, { code: "unavailable", message: "Service temporarily unavailable" });
      }
    }
  });
}
