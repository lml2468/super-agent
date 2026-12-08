import { randomUUID } from "node:crypto";
import { Temporal } from "@js-temporal/polyfill";
import { z } from "zod";
import type { Pool, PoolConnection, RowDataPacket } from "mysql2/promise";
import { jsonSchema, uuidSchema } from "../../../../../packages/connector-sdk/src/events.ts";
import type { Json } from "../../../../../packages/connector-sdk/src/events.ts";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";
import { canonicalJson, hashJson } from "../../platform/digest.ts";
import { transaction } from "../../platform/mysql.ts";
import { Problem } from "../../platform/problem.ts";
import { recordRestriction } from "../../platform/recovery/restrictions.ts";
import type { IngressStore } from "../ingress/store.ts";
import { fromSqlTime, latestDaily, nextDaily, toSqlTime } from "./calendar.ts";

const common = { payload: jsonSchema };
export const scheduleSpecSchema = z.discriminatedUnion("kind", [
  z.strictObject({ ...common, kind: z.literal("once"), dueAt: z.iso.datetime({ offset: true }) }),
  z.strictObject({
    ...common, kind: z.literal("daily"), zone: z.string().min(1).max(100),
    localTime: z.string().regex(/^([01]\d|2[0-3]):[0-5]\d$/),
    misfire: z.enum(["skip", "catch_up_latest"]), maxLagSeconds: z.number().int().min(1).max(86_400),
  }),
]);

export type ScheduleSpec = z.infer<typeof scheduleSpecSchema>;

interface Grant extends RowDataPacket {
  id: string;
  ownerId: string;
  sourceId: string;
  eventType: string;
  revision: string;
  remaining: number;
  state: "active" | "revoked";
  expiresAt: string;
}

interface Plan extends RowDataPacket {
  id: string;
  delegationId: string;
  delegationRevision: string;
  revision: string;
  nextNo: string;
  nextDueAt: string | null;
  state: "active" | "paused" | "closed";
  spec: ScheduleSpec;
  digest: Buffer;
}

const keys = (scope: Scope) => [scope.tenantId, scope.workspaceId];

async function dbNow(db: PoolConnection): Promise<Temporal.Instant> {
  const [rows] = await db.query<Array<RowDataPacket & { dbTime: string }>>("SELECT UTC_TIMESTAMP(6) AS dbTime");
  if (!rows[0]) throw new Error("Database time unavailable");
  return fromSqlTime(rows[0].dbTime);
}

async function grant(db: PoolConnection, scope: Scope, id: string): Promise<Grant | undefined> {
  const [rows] = await db.execute<Grant[]>(
    `SELECT BIN_TO_UUID(id) AS id,BIN_TO_UUID(owner_id) AS ownerId,BIN_TO_UUID(source_id) AS sourceId,
            event_type AS eventType,revision,remaining_wakes AS remaining,state,expires_at AS expiresAt
     FROM delegations WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) FOR UPDATE`,
    [...keys(scope), id],
  );
  return rows[0];
}

async function plan(db: PoolConnection, scope: Scope, id: string): Promise<Plan | undefined> {
  const [rows] = await db.execute<Plan[]>(
    `SELECT BIN_TO_UUID(id) AS id,BIN_TO_UUID(delegation_id) AS delegationId,delegation_revision AS delegationRevision,
            revision,next_no AS nextNo,next_due_at AS nextDueAt,state,spec,spec_digest AS digest
     FROM schedules WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) FOR UPDATE`,
    [...keys(scope), id],
  );
  return rows[0];
}

export class Schedules {
  readonly #pool: Pool;
  readonly #inbound: Pick<IngressStore, "acceptInTransaction">;

  constructor(pool: Pool, inbound: Pick<IngressStore, "acceptInTransaction">) {
    this.#pool = pool;
    this.#inbound = inbound;
  }

  async delegate(scope: Scope, input: { ownerId: string; sourceId: string; eventType: string; maximum: number; expiresAt: string }) {
    const { ownerId, sourceId, eventType, maximum, expiresAt } = z.strictObject({
      ownerId: uuidSchema, sourceId: uuidSchema,
      eventType: z.string().regex(/^[a-z][a-z0-9._-]{0,126}$/),
      maximum: z.number().int().min(1).max(100_000),
      expiresAt: z.iso.datetime({ offset: true }),
    }).parse(input);
    const id = randomUUID();
    await this.#pool.execute(
      `INSERT INTO delegations(tenant_id,workspace_id,id,owner_id,source_id,event_type,state,revision,remaining_wakes,expires_at)
       VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,'active',1,?,?)`,
      [...keys(scope), id, ownerId, sourceId, eventType, maximum, toSqlTime(Temporal.Instant.from(expiresAt))],
    );
    return id;
  }

  async create(actor: Scope & { id: string }, delegationId: string, slot: string, rawSpec: ScheduleSpec): Promise<string> {
    if (!slot || Buffer.byteLength(slot) > 160) throw new Problem(422, "schedule_slot", "Invalid plan slot");
    const spec = scheduleSpecSchema.parse(rawSpec);
    const digest = hashJson(spec);
    const id = randomUUID();
    return transaction(this.#pool, async (db) => {
      const authority = await grant(db, actor, delegationId);
      if (authority?.ownerId !== actor.id) throw new Problem(404, "delegation_missing", "Delegation not found");
      const [rows] = await db.execute<Array<RowDataPacket & { id: string; digest: Buffer }>>(
        `SELECT BIN_TO_UUID(id) AS id,spec_digest AS digest FROM schedules
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND delegation_id=UUID_TO_BIN(?) AND slot_key=? FOR UPDATE`,
        [...keys(actor), delegationId, Buffer.from(slot)],
      );
      if (rows[0]) {
        if (rows[0].digest.equals(digest)) return rows[0].id;
        throw new Problem(409, "schedule_conflict", "This plan slot has a different specification");
      }
      const now = await dbNow(db);
      if (authority.state !== "active" || authority.remaining === 0 || authority.expiresAt <= toSqlTime(now)) {
        throw new Problem(409, "delegation_inactive", "Delegation is no longer active");
      }
      let due: string;
      try {
        due = toSqlTime(spec.kind === "once" ? Temporal.Instant.from(spec.dueAt) : nextDaily(now, spec));
      } catch {
        throw new Problem(422, "schedule_calendar", "Invalid schedule time or zone");
      }
      if (due >= authority.expiresAt) throw new Problem(422, "schedule_expires", "Plan is due after the delegation expires");
      await db.execute(
        `INSERT INTO schedules(tenant_id,workspace_id,id,delegation_id,delegation_revision,slot_key,revision,
           spec,spec_digest,state,next_no,next_due_at)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,1,?,?,'active',1,?)`,
        [...keys(actor), id, delegationId, authority.revision, Buffer.from(slot), canonicalJson(spec), digest, due],
      );
      return id;
    });
  }

  async stop(actor: Scope & { id: string }, id: string, expectedRevision: string) {
    const pointer = await this.#pointer(actor, id);
    await transaction(this.#pool, async (db) => {
      const authority = await grant(db, actor, pointer);
      if (authority?.ownerId !== actor.id) throw new Problem(404, "schedule_missing", "Schedule not found");
      const current = await plan(db, actor, id);
      if (current?.revision !== expectedRevision) throw new Problem(409, "schedule_revision", "Schedule revision changed");
      if (current.state === "paused") return;
      await db.execute(
        `UPDATE schedules SET revision=revision+1,state='paused',next_due_at=NULL
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) AND state<>'paused'`,
        [...keys(actor), id],
      );
      await recordRestriction(db, {
        tenantId: actor.tenantId, workspaceId: actor.workspaceId,
        commandId: randomUUID(), kind: "schedule_stopped", subjectId: id, objectKey: "",
        revision: (BigInt(expectedRevision) + 1n).toString(),
      });
    });
  }

  async triggerOne(scope: Scope): Promise<boolean> {
    const [rows] = await this.#pool.execute<Array<RowDataPacket & { id: string; delegationId: string }>>(
      `SELECT BIN_TO_UUID(id) AS id,BIN_TO_UUID(delegation_id) AS delegationId
       FROM schedules WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)
         AND state='active' AND next_due_at<=UTC_TIMESTAMP(6) ORDER BY next_due_at,id LIMIT 1`,
      keys(scope),
    );
    const candidate = rows[0];
    if (!candidate) return false;
    return transaction(this.#pool, async (db) => {
      const authority = await grant(db, scope, candidate.delegationId);
      const current = await plan(db, scope, candidate.id);
      if (!authority || current?.state !== "active" || !current.nextDueAt) return false;
      const now = await dbNow(db);
      const nowSql = toSqlTime(now);
      if (current.nextDueAt > nowSql) return false;
      const spec = scheduleSpecSchema.parse(current.spec);
      let nominal = current.nextDueAt;
      let skippedFrom: string | null = null;
      let next: string | null = null;
      let reason = "";
      const [sources] = await db.execute<Array<RowDataPacket & { state: string }>>(
        `SELECT state FROM connector_instances
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) FOR SHARE`,
        [...keys(scope), authority.sourceId],
      );
      if (authority.state !== "active" || authority.revision !== current.delegationRevision
        || authority.expiresAt <= nowSql || authority.remaining === 0) {
        reason = "delegation_inactive";
      } else if (sources[0]?.state !== "active") {
        reason = "source_inactive";
      } else if (spec.kind === "daily") {
        if (now.epochMilliseconds - fromSqlTime(nominal).epochMilliseconds > spec.maxLagSeconds * 1000) {
          if (spec.misfire === "skip") {
            reason = "missed_window";
          } else {
            const latest = toSqlTime(latestDaily(now, spec));
            if (latest !== nominal) skippedFrom = nominal;
            nominal = latest;
          }
        }
        const nextOccurrence = toSqlTime(nextDaily(now, spec));
        if (nextOccurrence < authority.expiresAt) next = nextOccurrence;
      }

      let eventId: string | null = null;
      if (!reason) {
        const registered = await this.#inbound.acceptInTransaction(db, scope, authority.sourceId, {
          externalId: `schedule.${current.id}.${current.nextNo}`,
          type: authority.eventType,
          schemaVersion: 1,
          occurredAt: fromSqlTime(nominal).toString(),
          payload: spec.payload as Json,
        });
        eventId = registered.eventId;
        await db.execute(
          `UPDATE delegations SET remaining_wakes=remaining_wakes-1
           WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
          [...keys(scope), authority.id],
        );
        if (authority.remaining === 1) next = null;
      }
      await db.execute(
        `INSERT INTO schedule_occurrences(tenant_id,workspace_id,schedule_id,occurrence_no,schedule_revision,
           nominal_due_at,skipped_from,event_id,disposition,reason_code)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,?,?,UUID_TO_BIN(?),?,?)`,
        [...keys(scope), current.id, current.nextNo, current.revision, nominal, skippedFrom, eventId,
          eventId ? "accepted" : "suppressed", reason || null],
      );
      await db.execute(
        `UPDATE schedules SET state=?,next_no=next_no+1,next_due_at=?
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [next ? "active" : "closed", next, ...keys(scope), current.id],
      );
      return true;
    });
  }

  async #pointer(scope: Scope, id: string): Promise<string> {
    const [rows] = await this.#pool.execute<Array<RowDataPacket & { id: string }>>(
      `SELECT BIN_TO_UUID(delegation_id) AS id FROM schedules
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
      [...keys(scope), id],
    );
    if (!rows[0]) throw new Problem(404, "schedule_missing", "Schedule not found");
    return rows[0].id;
  }
}
