import { randomUUID } from "node:crypto";
import type { PoolConnection, RowDataPacket } from "mysql2/promise";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";

export async function queueNextTurn(db: PoolConnection, scope: Scope, ticketId: string) {
  const keys = [scope.tenantId, scope.workspaceId, ticketId];
  // Callers hold the ticket row lock while admitting inputs or settling the current turn.
  const [turns] = await db.execute<Array<RowDataPacket & { latest: string; active: string | null }>>(
    `SELECT COALESCE(MAX(turn_number),0) AS latest,SUM(state IN ('queued','running','waiting','paused')) AS active
     FROM ticket_turns WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND ticket_id=UUID_TO_BIN(?)`, keys,
  );
  if (Number(turns[0]?.active ?? 0) > 0) return;
  const id = randomUUID();
  await db.execute(
    `INSERT INTO ticket_turns(tenant_id,workspace_id,ticket_id,id,turn_number,state,queued_at)
     VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,'queued',UTC_TIMESTAMP(6))`,
    [...keys, id, (BigInt(turns[0]?.latest ?? "0") + 1n).toString()],
  );
  return id;
}
