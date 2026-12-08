import { randomUUID } from "node:crypto";
import type { Pool, PoolConnection, RowDataPacket } from "mysql2/promise";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";
import type { EffectExecutionPort, EffectObservation, ExecutorIdentity, Publication } from "../../../../../packages/internal-protocol/src/effects.ts";
import type { Json } from "../../../../../packages/connector-sdk/src/events.ts";
import { canonicalJson, hashJson } from "../../platform/digest.ts";
import { transaction } from "../../platform/mysql.ts";
import { Problem } from "../../platform/problem.ts";
import type { OutboundPolicy } from "../effects/policy.ts";
import { applyObservation } from "../effects/observations.ts";
import type { EffectStatus, EffectValue } from "../effects/observations.ts";

const keys = (scope: Scope) => [scope.tenantId, scope.workspaceId];

interface Grant extends RowDataPacket {
  id: string;
  revision: string;
  expiresAt: string;
  recipientId: string;
}

interface Notice extends Grant {
  connectorId: string;
  executionId: string;
  capability: string;
  version: number;
  targetKey: Buffer;
  body: Json;
  eligible: string | number;
  state: EffectStatus;
  effect: EffectValue;
  conflict: number | string;
}

interface Permit extends RowDataPacket {
  id: string;
  generation: string;
  consumed: string | null;
  usable: number | string;
}

export async function createNoticeGrant(pool: Pool, scope: Scope, input: {
  ruleId: string; permissionId: string; remaining: number; expiresAt: string;
}): Promise<string> {
  if (!Number.isInteger(input.remaining) || input.remaining < 1) throw new RangeError("Invalid notice allowance");
  const id = randomUUID();
  const expiry = new Date(input.expiresAt).toISOString();
  return transaction(pool, async (db) => {
    const [rows] = await db.execute<Array<RowDataPacket & {
      ruleRevision: string; permissionRevision: string; recipientId: string;
    }>>(
      `SELECT r.revision AS ruleRevision,p.revision AS permissionRevision,BIN_TO_UUID(r.recipient_id) AS recipientId
       FROM event_rules r JOIN effect_permissions p ON r.tenant_id=p.tenant_id AND r.workspace_id=p.workspace_id
       WHERE r.tenant_id=UUID_TO_BIN(?) AND r.workspace_id=UUID_TO_BIN(?) AND r.id=UUID_TO_BIN(?) AND p.id=UUID_TO_BIN(?)
         AND r.enabled=TRUE AND r.target='critical_inbox' AND p.state='active' AND p.capability='notice.deliver' FOR SHARE`,
      [...keys(scope), input.ruleId, input.permissionId],
    );
    const authorization = rows[0];
    if (!authorization) throw new Problem(409, "notice_grant_invalid", "Notice rule or delivery permission is unavailable");
    await db.execute(
      `INSERT INTO notice_grants(tenant_id,workspace_id,id,rule_id,rule_revision,permission_id,permission_revision,
                                recipient_id,revision,state,remaining,expires_at)
       VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,UUID_TO_BIN(?),?,UUID_TO_BIN(?),1,'active',?,?)`,
      [...keys(scope), id, input.ruleId, authorization.ruleRevision, input.permissionId, authorization.permissionRevision,
        authorization.recipientId, input.remaining, expiry.replace("T", " ").slice(0, -1)],
    );
    return id;
  });
}

export async function planCriticalNotice(db: PoolConnection, scope: Scope, input: {
  ruleId: string; ruleRevision: string; recipientId: string; eventId: string; eventType: string;
  signal?: { occurrenceId: string; severity: number };
}) {
  const [grants] = await db.execute<Grant[]>(
    `SELECT BIN_TO_UUID(id) AS id,revision FROM notice_grants
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND rule_id=UUID_TO_BIN(?)
       AND rule_revision=? AND recipient_id=UUID_TO_BIN(?) AND state='active'
       AND expires_at>UTC_TIMESTAMP(6) AND remaining>0 ORDER BY id FOR UPDATE`,
    [...keys(scope), input.ruleId, input.ruleRevision, input.recipientId],
  );
  for (const grant of grants) {
    await db.execute(
      `INSERT INTO notice_deliveries(tenant_id,workspace_id,id,event_id,grant_id,grant_revision,execution_id,body,state)
       VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,UUID_TO_BIN(?),?,'ready')`,
      [...keys(scope), randomUUID(), input.eventId, grant.id, grant.revision, randomUUID(),
        canonicalJson({ template: "critical-event", eventType: input.eventType, ...(input.signal ? { signal: input.signal } : {}) })],
    );
    await db.execute(
      `UPDATE notice_grants SET remaining=remaining-1 WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
      [...keys(scope), grant.id],
    );
  }
}

async function lockNotice(db: PoolConnection, scope: Scope, id: string): Promise<Notice> {
  const [rows] = await db.execute<Notice[]>(
    `SELECT BIN_TO_UUID(n.id) AS id,BIN_TO_UUID(n.execution_id) AS executionId,
            BIN_TO_UUID(g.recipient_id) AS recipientId,g.revision,g.expires_at AS expiresAt,
            BIN_TO_UUID(p.connector_id) AS connectorId,p.capability,p.capability_version AS version,p.target_key AS targetKey,
            n.body,n.state,n.effect,n.evidence_conflict AS conflict,
            (g.state='active' AND g.revision=n.grant_revision AND g.expires_at>UTC_TIMESTAMP(6)
             AND r.enabled=TRUE AND r.revision=g.rule_revision AND r.recipient_id=g.recipient_id
             AND p.state='active' AND p.revision=g.permission_revision
             AND receiver.state='active' AND source.state='active') AS eligible
     FROM notice_deliveries n
     JOIN notice_grants g ON g.tenant_id=n.tenant_id AND g.workspace_id=n.workspace_id AND g.id=n.grant_id
     JOIN event_rules r ON r.tenant_id=n.tenant_id AND r.workspace_id=n.workspace_id AND r.id=g.rule_id
     JOIN effect_permissions p ON p.tenant_id=n.tenant_id AND p.workspace_id=n.workspace_id AND p.id=g.permission_id
     JOIN connector_instances source ON source.tenant_id=n.tenant_id AND source.workspace_id=n.workspace_id AND source.id=r.connector_id
     JOIN connector_instances receiver ON receiver.tenant_id=n.tenant_id AND receiver.workspace_id=n.workspace_id AND receiver.id=p.connector_id
     WHERE n.tenant_id=UUID_TO_BIN(?) AND n.workspace_id=UUID_TO_BIN(?) AND n.id=UUID_TO_BIN(?) FOR UPDATE`,
    [...keys(scope), id],
  );
  if (!rows[0]) throw new Problem(404, "notice_missing", "Notice delivery not found");
  return rows[0];
}

async function permitFor(db: PoolConnection, scope: Scope, id: string): Promise<Permit | undefined> {
  const [rows] = await db.execute<Permit[]>(
    `SELECT BIN_TO_UUID(id) AS id,recovery_generation AS generation,consumed_at AS consumed,
            (valid_until>UTC_TIMESTAMP(6)) AS usable
     FROM notice_dispatches
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND action_id=UUID_TO_BIN(?) FOR UPDATE`,
    [...keys(scope), id],
  );
  return rows[0];
}

async function state(db: PoolConnection, scope: Scope, id: string, value: EffectStatus, effect: EffectValue, conflict = false) {
  await db.execute(
    `UPDATE notice_deliveries SET state=?,effect=?,evidence_conflict=?
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
    [value, effect, conflict, ...keys(scope), id],
  );
}

export class NoticeStore implements EffectExecutionPort {
  readonly #pool: Pool;
  readonly #policy: OutboundPolicy;

  constructor(pool: Pool, policy: OutboundPolicy) {
    this.#pool = pool;
    this.#policy = policy;
  }

  async commitDispatch(scope: Scope, noticeId: string): Promise<string | undefined> {
    const generation = await this.#policy.generation(scope);
    return transaction(this.#pool, async (db) => {
      const notice = await lockNotice(db, scope, noticeId);
      const existing = await permitFor(db, scope, noticeId);
      if (existing) return existing.generation === generation ? existing.id : undefined;
      if (notice.state !== "ready") return;
      if (Number(notice.eligible) !== 1) {
        await state(db, scope, noticeId, "blocked", "none");
        return;
      }
      const permit = randomUUID();
      await db.execute(
        `INSERT INTO notice_dispatches(tenant_id,workspace_id,action_id,id,recovery_generation,issued_at,valid_until)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,UTC_TIMESTAMP(6),
           LEAST(?,TIMESTAMPADD(SECOND,20,UTC_TIMESTAMP(6))))`,
        [...keys(scope), noticeId, permit, generation, notice.expiresAt],
      );
      await state(db, scope, noticeId, "dispatching", "unknown");
      return permit;
    });
  }

  async consume(scope: ExecutorIdentity, noticeId: string, permitId: string): Promise<Publication | undefined> {
    const generation = await this.#policy.generation(scope);
    return transaction(this.#pool, async (db) => {
      const notice = await lockNotice(db, scope, noticeId);
      if (notice.connectorId !== scope.connectorId) throw new Problem(404, "notice_missing", "Notice delivery not found");
      const permit = await permitFor(db, scope, noticeId);
      if (notice.state !== "dispatching" || permit?.id !== permitId || permit.generation !== generation || permit.consumed) return;
      if (Number(notice.eligible) !== 1 || Number(permit.usable) !== 1) {
        await state(db, scope, noticeId, "blocked", "none");
        return;
      }
      const [basis] = await db.execute<Array<RowDataPacket & {
        source: string; sourceKey: Buffer; sourceVersion: Buffer; occurrence: Buffer | null;
        level: number | string | null; ruleId: string;
      }>>(
        `SELECT BIN_TO_UUID(e.connector_id) AS source,e.external_id AS sourceKey,e.source_revision AS sourceVersion,
                o.source_occurrence AS occurrence,n.body->>'$.signal.severity' AS level,BIN_TO_UUID(g.rule_id) AS ruleId
         FROM notice_deliveries n JOIN ingress_events e ON e.tenant_id=n.tenant_id AND e.workspace_id=n.workspace_id AND e.id=n.event_id
         JOIN notice_grants g ON g.tenant_id=n.tenant_id AND g.workspace_id=n.workspace_id AND g.id=n.grant_id
         LEFT JOIN signal_evidence s ON s.tenant_id=n.tenant_id AND s.workspace_id=n.workspace_id AND s.event_id=n.event_id
         LEFT JOIN signal_occurrences o ON o.tenant_id=s.tenant_id AND o.workspace_id=s.workspace_id AND o.id=s.occurrence_id
         WHERE n.tenant_id=UUID_TO_BIN(?) AND n.workspace_id=UUID_TO_BIN(?) AND n.id=UUID_TO_BIN(?)`, [...keys(scope), noticeId],
      );
      if (!basis[0]) throw new Error("Notice publication source is unavailable");
      const input = basis[0];
      const operationKey = hashJson({ kind: "notice", rule: input.ruleId, source: input.source, recipient: notice.recipientId,
        channel: notice.connectorId, target: notice.targetKey.toString("hex"),
        event: input.occurrence ? [input.occurrence.toString("hex"), Number(input.level)] : [input.sourceKey.toString("hex"), input.sourceVersion.toString("hex")],
      }).toString("hex");
      await db.execute(
        `UPDATE notice_dispatches SET consumed_at=UTC_TIMESTAMP(6)
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [...keys(scope), permitId],
      );
      return {
        actionId: noticeId, executionId: notice.executionId, document: notice.body, operationKey,
        capability: {
          connectorId: notice.connectorId, capability: notice.capability,
          version: notice.version, target: notice.targetKey.toString("utf8"),
        },
      };
    });
  }

  async record(scope: ExecutorIdentity, noticeId: string, executionId: string, evidence: EffectObservation): Promise<void> {
    if (!evidence.evidence || evidence.evidence.length > 2000) throw new Problem(422, "evidence_invalid", "Invalid evidence");
    const digest = hashJson({ outcome: evidence.outcome, evidence: evidence.evidence });
    await transaction(this.#pool, async (db) => {
      const notice = await lockNotice(db, scope, noticeId);
      const permit = await permitFor(db, scope, noticeId);
      if (notice.connectorId !== scope.connectorId || notice.executionId !== executionId || !permit?.consumed) {
        throw new Problem(404, "execution_missing", "No matching dispatched notice");
      }
      const [rows] = await db.execute<Array<RowDataPacket & { digest: Buffer }>>(
        `SELECT digest FROM notice_observations WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)
           AND action_id=UUID_TO_BIN(?) AND observation_id=UUID_TO_BIN(?)`,
        [...keys(scope), noticeId, evidence.id],
      );
      if (rows[0]) {
        if (rows[0].digest.equals(digest)) return;
        throw new Problem(409, "observation_conflict", "Conflicting notice observation");
      }
      await db.execute(
        `INSERT INTO notice_observations(tenant_id,workspace_id,action_id,observation_id,digest,outcome,evidence,observed_at)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,?,UTC_TIMESTAMP(6))`,
        [...keys(scope), noticeId, evidence.id, digest, evidence.outcome, evidence.evidence],
      );
      const projection = applyObservation({ state: notice.state, effect: notice.effect, conflict: Number(notice.conflict) === 1 }, evidence.outcome);
      await state(db, scope, noticeId, projection.state, projection.effect, projection.conflict);
    });
  }
}
