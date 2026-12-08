import type { Pool, PoolConnection, RowDataPacket } from "mysql2/promise";
import type { Json } from "../../../../../packages/connector-sdk/src/events.ts";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";
import { canonicalJson } from "../../platform/digest.ts";
import { Problem } from "../../platform/problem.ts";
import { transaction } from "../../platform/mysql.ts";
import { requireCurrentPreferences } from "../memory/preferences.ts";

type Owner = Scope & { id: string };
const keys = (scope: Scope) => [scope.tenantId, scope.workspaceId];

export async function note(db: PoolConnection, scope: Scope, ticketId: string, kind: string, details: Json = {}) {
  await db.execute(
    `INSERT INTO ticket_events(tenant_id,workspace_id,ticket_id,kind,details,recorded_at)
     VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,UTC_TIMESTAMP(6))`,
    [...keys(scope), ticketId, kind, canonicalJson(details)],
  );
}

interface OwnerTicket extends RowDataPacket {
  state: string;
  revision: string;
  basis: number | string;
}

async function access(db: PoolConnection, user: Owner, id: string): Promise<OwnerTicket> {
  const [rows] = await db.execute<OwnerTicket[]>(
    `SELECT t.state,t.revision,(c.state='active') AS basis FROM tickets t
     JOIN ingress_events e ON e.tenant_id=t.tenant_id AND e.workspace_id=t.workspace_id AND e.id=t.first_event_id
     JOIN connector_instances c ON c.tenant_id=e.tenant_id AND c.workspace_id=e.workspace_id AND c.id=e.connector_id
     WHERE t.tenant_id=UUID_TO_BIN(?) AND t.workspace_id=UUID_TO_BIN(?) AND t.id=UUID_TO_BIN(?)
       AND t.owner_id=UUID_TO_BIN(?) FOR SHARE`,
    [...keys(user), id, user.id],
  );
  const row = rows[0];
  if (!row || Number(row.basis) !== 1) throw new Problem(404, "ticket_missing", "Ticket not found");
  return row;
}

export async function ticketView(pool: Pool, user: Owner, id: string) {
  return transaction(pool, async (db) => {
    const ticket = await access(db, user, id);
    const [turns] = await db.execute<Array<RowDataPacket & { id: string }>>(
      `SELECT BIN_TO_UUID(id) AS id,turn_number AS turnNumber,state FROM ticket_turns
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND ticket_id=UUID_TO_BIN(?) ORDER BY turn_number`,
      [...keys(user), id],
    );
    const [waits] = await db.execute<Array<RowDataPacket & { attemptId: string }>>(
      `SELECT BIN_TO_UUID(w.id) AS id,BIN_TO_UUID(w.attempt_id) AS attemptId,w.revision,w.prompt,w.deadline_at AS deadlineAt,
              BIN_TO_UUID(l.action_id) AS actionId
       FROM turn_waits w JOIN ticket_turns t
       ON t.tenant_id=w.tenant_id AND t.workspace_id=w.workspace_id AND t.id=w.turn_id
       LEFT JOIN turn_effect_waits l ON l.tenant_id=w.tenant_id AND l.workspace_id=w.workspace_id AND l.wait_id=w.id
       WHERE t.tenant_id=UUID_TO_BIN(?) AND t.workspace_id=UUID_TO_BIN(?) AND t.ticket_id=UUID_TO_BIN(?) AND w.state='open'`,
      [...keys(user), id],
    );
    const [outputs] = await db.execute<Array<RowDataPacket & { id: string; attemptId: string }>>(
      `SELECT BIN_TO_UUID(o.id) AS id,BIN_TO_UUID(o.attempt_id) AS attemptId,LOWER(HEX(o.digest)) AS digest,
              (SELECT v.verdict FROM output_verdicts v
               WHERE v.tenant_id=o.tenant_id AND v.workspace_id=o.workspace_id AND v.output_id=o.id
               ORDER BY v.recorded_at DESC,v.verification_id DESC LIMIT 1) AS verification
       FROM ticket_outputs o
       WHERE o.tenant_id=UUID_TO_BIN(?) AND o.workspace_id=UUID_TO_BIN(?) AND o.ticket_id=UUID_TO_BIN(?)
       ORDER BY o.created_at DESC,o.id LIMIT 20`,
      [...keys(user), id],
    );
    async function visible(rows: Array<RowDataPacket & { attemptId: string }>) {
      const records = [];
      for (const row of rows) {
        try {
          await requireCurrentPreferences(db, user, row.attemptId);
          const { attemptId: _attemptId, ...details } = row;
          records.push(details);
        } catch (error) {
          if (!(error instanceof Problem) || error.code !== "context_invalidated") throw error;
        }
      }
      return records;
    }
    const readable = await visible(outputs);
    for (const output of readable) {
      const [artifacts] = await db.execute<RowDataPacket[]>(
        `SELECT BIN_TO_UUID(a.id) AS id,LOWER(HEX(a.sha256)) AS sha256,a.bytes
         FROM artifact_references r JOIN artifacts a ON a.tenant_id=r.tenant_id AND a.workspace_id=r.workspace_id AND a.id=r.artifact_id
         WHERE r.tenant_id=UUID_TO_BIN(?) AND r.workspace_id=UUID_TO_BIN(?) AND r.reference_id=UUID_TO_BIN(?) AND a.state='referenced'
         ORDER BY a.id LIMIT 16`,
        [...keys(user), output.id],
      );
      if (artifacts.length) output.artifacts = artifacts;
    }
    return { id, state: ticket.state, revision: ticket.revision, turns, waits: await visible(waits), outputs: readable };
  });
}

export async function ticketEvents(pool: Pool, user: Owner, id: string, seq: string) {
  return transaction(pool, async (db) => {
    await access(db, user, id);
    const [items] = await db.execute<Array<RowDataPacket & {
      eventSeq: string; kind: string; details: Json; recordedAt: string;
    }>>(
      `SELECT CAST(seq AS CHAR) AS eventSeq,kind,details,recorded_at AS recordedAt FROM ticket_events
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND ticket_id=UUID_TO_BIN(?) AND seq>?
       ORDER BY seq LIMIT 100`,
      [...keys(user), id, seq],
    );
    return items.map(({ eventSeq, kind, details, recordedAt }) => ({ kind, details, recordedAt, cursor: `${id}:${eventSeq}` }));
  });
}
