import type { Pool, RowDataPacket } from "mysql2/promise";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";
import type { ExecutorIdentity } from "../../../../../packages/internal-protocol/src/effects.ts";
import { transaction } from "../../platform/mysql.ts";

const keys = (scope: Scope) => [scope.tenantId, scope.workspaceId];
const tables = {
  ticket: {
    actions: "ticket_actions", dispatches: "action_dispatches",
    grant: "", permission: "a.permission_id",
    retry: `LEFT JOIN action_retry_permits r ON r.tenant_id=a.tenant_id AND r.workspace_id=a.workspace_id AND r.action_id=a.id`,
    selectedPermit: "COALESCE(r.id,d.id)", consumed: "IF(r.id IS NULL,d.consumed_at,r.consumed_at)", expires: "COALESCE(r.valid_until,d.valid_until)",
  },
  notice: {
    actions: "notice_deliveries", dispatches: "notice_dispatches",
    grant: `JOIN notice_grants g ON g.tenant_id=a.tenant_id AND g.workspace_id=a.workspace_id AND g.id=a.grant_id`,
    permission: "g.permission_id", retry: "", selectedPermit: "d.id", consumed: "d.consumed_at", expires: "d.valid_until",
  },
} as const;
export type EffectKind = keyof typeof tables;
interface Work extends RowDataPacket {
  actionId: string;
  permitId: string;
  executionId: string;
}

export class EffectWork {
  readonly #pool: Pool;

  constructor(pool: Pool) {
    this.#pool = pool;
  }

  async prepare(scope: Scope, kind: EffectKind, commit: (scope: Scope, id: string) => Promise<string | undefined>) {
    const { actions } = tables[kind];
    const [rows] = await this.#pool.execute<Array<RowDataPacket & { actionId: string }>>(
      `SELECT BIN_TO_UUID(id) AS actionId FROM ${actions}
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND state='ready' ORDER BY id LIMIT 1`, keys(scope),
    );
    if (!rows[0]) return false;
    await commit(scope, rows[0].actionId);
    return true;
  }

  async expire(scope: Scope, kind: EffectKind) {
    const { actions, dispatches, retry, expires } = tables[kind];
    return transaction(this.#pool, async (db) => {
      const [rows] = await db.execute<Array<RowDataPacket & { actionId: string; sent: number | string }>>(
        `SELECT BIN_TO_UUID(a.id) AS actionId,(d.consumed_at IS NOT NULL) AS sent
         FROM ${actions} a JOIN ${dispatches} d ON d.tenant_id=a.tenant_id AND d.workspace_id=a.workspace_id AND d.action_id=a.id
         ${retry} WHERE a.tenant_id=UUID_TO_BIN(?) AND a.workspace_id=UUID_TO_BIN(?) AND a.state='dispatching'
           AND ${expires}<=UTC_TIMESTAMP(6) ORDER BY a.id LIMIT 1 FOR UPDATE OF a,d SKIP LOCKED`, keys(scope),
      );
      const candidate = rows[0];
      if (!candidate) return false;
      const sent = Number(candidate.sent) === 1;
      await db.execute(
        `UPDATE ${actions} SET state=?,effect=? WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [sent ? "unknown" : "blocked", sent ? "unknown" : "none", ...keys(scope), candidate.actionId],
      );
      return true;
    });
  }

  async next(actor: ExecutorIdentity, kind: EffectKind) {
    const { actions, dispatches, grant, permission, retry, selectedPermit, consumed, expires } = tables[kind];
    const from = `FROM ${actions} a JOIN ${dispatches} d ON d.tenant_id=a.tenant_id AND d.workspace_id=a.workspace_id AND d.action_id=a.id
      ${grant} ${retry}
      JOIN effect_permissions p ON p.tenant_id=a.tenant_id AND p.workspace_id=a.workspace_id AND p.id=${permission}
      JOIN connector_instances c ON c.tenant_id=p.tenant_id AND c.workspace_id=p.workspace_id AND c.id=p.connector_id AND c.state='active'`;
    const where = `WHERE a.tenant_id=UUID_TO_BIN(?) AND a.workspace_id=UUID_TO_BIN(?) AND p.connector_id=UUID_TO_BIN(?)`;
    const identity = [...keys(actor), actor.connectorId];
    return transaction(this.#pool, async (db) => {
      const [sends] = await db.execute<Work[]>(
        `SELECT BIN_TO_UUID(a.id) AS actionId,BIN_TO_UUID(${selectedPermit}) AS permitId ${from} ${where}
           AND a.state='dispatching' AND p.state='active' AND ${consumed} IS NULL AND ${expires}>UTC_TIMESTAMP(6)
         ORDER BY d.valid_until,a.id LIMIT 1`, identity,
      );
      const send = sends[0];
      if (send) return { kind: "send" as const, actionId: send.actionId, permitId: send.permitId };
      const [lookups] = await db.execute<Work[]>(
        `SELECT BIN_TO_UUID(a.id) AS actionId,BIN_TO_UUID(a.execution_id) AS executionId ${from}
         LEFT JOIN effect_lookup_limits l ON l.tenant_id=a.tenant_id AND l.workspace_id=a.workspace_id AND l.action_id=a.id AND l.effect_kind=?
         ${where} AND a.state='unknown' AND d.consumed_at IS NOT NULL AND (l.next_lookup_at IS NULL OR l.next_lookup_at<=UTC_TIMESTAMP(6))
         ORDER BY l.next_lookup_at,a.id LIMIT 1 FOR UPDATE OF a SKIP LOCKED`, [kind, ...identity],
      );
      const lookup = lookups[0];
      if (!lookup) return null;
      await db.execute(
        `INSERT INTO effect_lookup_limits(tenant_id,workspace_id,effect_kind,action_id,next_lookup_at)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),?,UUID_TO_BIN(?),TIMESTAMPADD(SECOND,30,UTC_TIMESTAMP(6)))
         ON DUPLICATE KEY UPDATE next_lookup_at=TIMESTAMPADD(SECOND,30,UTC_TIMESTAMP(6))`,
        [...keys(actor), kind, lookup.actionId],
      );
      return { kind: "lookup" as const, actionId: lookup.actionId, executionId: lookup.executionId };
    });
  }
}
