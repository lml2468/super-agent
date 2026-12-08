import { createHash, randomUUID } from "node:crypto";
import type { PoolConnection, RowDataPacket } from "mysql2/promise";
import type { Json } from "../../../../../packages/connector-sdk/src/events.ts";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";

export interface SignalProjection {
  occurrenceField: string;
  severityField: string;
  deliveryLevels: number[];
}
const keys = (scope: Scope) => [scope.tenantId, scope.workspaceId];

export async function signalEvidence(db: PoolConnection, scope: Scope, eventId: string, ruleId: string, payload: Json, policy: SignalProjection) {
  const { occurrenceField, severityField, deliveryLevels } = policy;
  if (!payload || typeof payload !== "object" || Array.isArray(payload)) return { allowNotice: false };
  const occurrence = Object.hasOwn(payload, occurrenceField) ? payload[occurrenceField] : undefined;
  const level = Object.hasOwn(payload, severityField) ? payload[severityField] : undefined;
  if (typeof occurrence !== "string" || !occurrence.trim() || Buffer.byteLength(occurrence) > 255
        || typeof level !== "number" || !Number.isInteger(level) || level < 1 || level > 3) {
    return { allowNotice: false };
  }
  const sourceOccurrence = createHash("sha256").update(occurrence).digest();
  await db.execute(
    `INSERT INTO signal_occurrences(tenant_id,workspace_id,id,rule_id,source_occurrence,last_event_id)
     VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,UUID_TO_BIN(?)) ON DUPLICATE KEY UPDATE id=signal_occurrences.id`,
    [...keys(scope), randomUUID(), ruleId, sourceOccurrence, eventId],
  );
  const [rows] = await db.execute<Array<RowDataPacket & { id: string; level: number | string }>>(
    `SELECT BIN_TO_UUID(id) AS id,highest_level AS level FROM signal_occurrences
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND rule_id=UUID_TO_BIN(?) AND source_occurrence=? FOR UPDATE`,
    [...keys(scope), ruleId, sourceOccurrence],
  );
  const [row] = rows;
  if (!row) throw new Error("Signal occurrence is missing");
  await db.execute(
    `INSERT INTO signal_evidence(tenant_id,workspace_id,event_id,occurrence_id)
     VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?))`,
    [...keys(scope), eventId, row.id],
  );
  await db.execute(
    `UPDATE signal_occurrences SET last_event_id=UUID_TO_BIN(?),highest_level=GREATEST(highest_level,?),observations=observations+1
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
    [eventId, level, ...keys(scope), row.id],
  );
  return { allowNotice: level > Number(row.level) && deliveryLevels.includes(level), occurrenceId: row.id, level };
}
