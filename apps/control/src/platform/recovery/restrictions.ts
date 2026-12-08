import type { Pool, PoolConnection, RowDataPacket } from "mysql2/promise";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";
import { transaction } from "../mysql.ts";
import { restrictionSchema } from "./journal.ts";
import type { FileRestrictionJournal, Restriction } from "./journal.ts";

type RecordInput = Omit<Restriction, "acceptedAt">;
const keys = (scope: Scope) => [scope.tenantId, scope.workspaceId];

export async function recordRestriction(db: PoolConnection, input: RecordInput) {
  const record = restrictionSchema.omit({ acceptedAt: true }).parse(input);
  await db.execute(
    `INSERT INTO recovery_restrictions(tenant_id,workspace_id,command_id,kind,subject_id,object_key,revision,accepted_at)
     VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,UUID_TO_BIN(?),?,?,UTC_TIMESTAMP(6))`,
    [...keys(record), record.commandId, record.kind, record.subjectId, Buffer.from(record.objectKey), record.revision],
  );
}

export async function archiveOne(pool: Pool, journal: FileRestrictionJournal, scope: Scope): Promise<boolean> {
  const [records] = await pool.execute<Array<RowDataPacket & Omit<Restriction, "objectKey"> & { objectKey: Buffer }>>(
    `SELECT BIN_TO_UUID(tenant_id) AS tenantId,BIN_TO_UUID(workspace_id) AS workspaceId,BIN_TO_UUID(command_id) AS commandId,
            kind,BIN_TO_UUID(subject_id) AS subjectId,object_key AS objectKey,revision,accepted_at AS acceptedAt
     FROM recovery_restrictions WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND protected_at IS NULL
     ORDER BY accepted_at,command_id LIMIT 1`,
    keys(scope),
  );
  const input = records[0];
  if (!input) return false;
  const record = restrictionSchema.parse({ ...input, objectKey: input.objectKey.toString("utf8") });
  await journal.preserve(record);
  await pool.execute(
    `UPDATE recovery_restrictions SET protected_at=UTC_TIMESTAMP(6)
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND command_id=UUID_TO_BIN(?) AND protected_at IS NULL`,
    [...keys(scope), record.commandId],
  );
  return true;
}

export async function replayRestrictions(pool: Pool, journal: FileRestrictionJournal, scope: Scope): Promise<number> {
  const records = await journal.records(scope);
  for (const record of records) {
    await transaction(pool, async (db) => {
      if (record.kind === "connector_disconnected") {
        await db.execute(
          `UPDATE connector_instances SET state='revoked',revision=?
           WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) AND revision<?`,
          [record.revision, ...keys(scope), record.subjectId, record.revision],
        );
      } else if (record.kind === "effect_revoked") {
        await db.execute(
          `UPDATE effect_permissions SET state='revoked',revision=?
           WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) AND revision<?`,
          [record.revision, ...keys(scope), record.subjectId, record.revision],
        );
      } else if (record.kind === "schedule_stopped") {
        await db.execute(
          `UPDATE schedules SET state='paused',next_due_at=NULL,revision=?
           WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) AND revision<?`,
          [record.revision, ...keys(scope), record.subjectId, record.revision],
        );
      } else if (record.kind === "ticket_stopped") {
        const [tickets] = await db.execute<Array<RowDataPacket & { revision: string }>>(
          "SELECT revision FROM tickets WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) FOR UPDATE",
          [...keys(scope), record.subjectId],
        );
        if (tickets[0] && BigInt(tickets[0].revision) < BigInt(record.revision)) {
          await db.execute(
            "UPDATE tickets SET state='closed',revision=? WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)",
            [record.revision, ...keys(scope), record.subjectId],
          );
          await db.execute(
            "UPDATE ticket_mandates SET state='revoked',revision=revision+1 WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND ticket_id=UUID_TO_BIN(?)",
            [...keys(scope), record.subjectId],
          );
        }
      } else {
        await db.execute(
          `INSERT INTO user_preferences(tenant_id,workspace_id,owner_id,preference_key,revision,state,updated_at)
           VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,'forgotten',UTC_TIMESTAMP(6)) AS limitation
           ON DUPLICATE KEY UPDATE
             state=IF(user_preferences.revision<limitation.revision,'forgotten',user_preferences.state),
             preference_value=IF(user_preferences.revision<limitation.revision,NULL,user_preferences.preference_value),
             source_id=IF(user_preferences.revision<limitation.revision,NULL,user_preferences.source_id),
             revision=GREATEST(user_preferences.revision,limitation.revision)`,
          [...keys(scope), record.subjectId, Buffer.from(record.objectKey), record.revision],
        );
      }
    });
  }
  // The journal alone does not prove coverage. This function never opens an effect gate.
  return records.length;
}
