import { randomUUID } from "node:crypto";
import type { Pool, PoolConnection, RowDataPacket } from "mysql2/promise";
import { z } from "zod";
import { jsonSchema, uuidSchema } from "../../../../../packages/connector-sdk/src/events.ts";
import type { Json } from "../../../../../packages/connector-sdk/src/events.ts";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";
import { canonicalJson } from "../../platform/digest.ts";
import { transaction } from "../../platform/mysql.ts";
import { Problem } from "../../platform/problem.ts";
import { recordRestriction } from "../../platform/recovery/restrictions.ts";

const keySchema = z.string().regex(/^[a-z][a-z0-9._-]{0,126}$/);
const editSchema = z.strictObject({
  expectedRevision: z.string().regex(/^(0|[1-9][0-9]{0,19})$/),
  value: jsonSchema,
  sourceId: uuidSchema.optional(),
});

type Actor = Scope & { id: string };
type Database = Pool | PoolConnection;
export type PreferenceEdit = z.infer<typeof editSchema>;
interface Preference extends RowDataPacket {
  preferenceKey: Buffer;
  revision: string;
  value: Json;
}

const args = (scope: Scope) => [scope.tenantId, scope.workspaceId];

export async function setPreference(pool: Pool, user: Actor, key: string, input: PreferenceEdit) {
  const name = Buffer.from(keySchema.parse(key));
  const command = editSchema.parse(input);
  const document = canonicalJson(command.value);
  if (Buffer.byteLength(document) > 16 * 1024) throw new Problem(422, "preference_too_large", "Preference is too large");
  return transaction(pool, async (db) => {
    await db.execute(
      `INSERT INTO user_preferences(tenant_id,workspace_id,owner_id,preference_key,revision,state,updated_at)
       VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,0,'forgotten',UTC_TIMESTAMP(6))
       ON DUPLICATE KEY UPDATE revision=user_preferences.revision`,
      [...args(user), user.id, name],
    );
    const [rows] = await db.execute<Array<RowDataPacket & { revision: string }>>(
      `SELECT revision FROM user_preferences
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND owner_id=UUID_TO_BIN(?) AND preference_key=? FOR UPDATE`,
      [...args(user), user.id, name],
    );
    if (rows[0]?.revision !== command.expectedRevision) {
      throw new Problem(409, "preference_revision", "Preference revision changed");
    }
    if (command.sourceId) {
      const [sources] = await db.execute<Array<RowDataPacket & { state: string }>>(
        `SELECT state FROM connector_instances
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) FOR SHARE`,
        [...args(user), command.sourceId],
      );
      if (sources[0]?.state !== "active") throw new Problem(404, "source_missing", "Active source not found");
    }
    const revision = (BigInt(command.expectedRevision) + 1n).toString();
    await db.execute(
      `UPDATE user_preferences SET revision=?,state='active',preference_value=?,source_id=UUID_TO_BIN(?),updated_at=UTC_TIMESTAMP(6)
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND owner_id=UUID_TO_BIN(?) AND preference_key=?`,
      [revision, document, command.sourceId ?? null, ...args(user), user.id, name],
    );
    return revision;
  });
}

export async function forgetPreference(pool: Pool, user: Actor, key: string, expectedRevision: string) {
  const name = Buffer.from(keySchema.parse(key));
  return transaction(pool, async (db) => {
    const [rows] = await db.execute<Array<RowDataPacket & { revision: string }>>(
      `SELECT revision FROM user_preferences
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND owner_id=UUID_TO_BIN(?) AND preference_key=? FOR UPDATE`,
      [...args(user), user.id, name],
    );
    if (!rows[0]) throw new Problem(404, "preference_missing", "Preference not found");
    if (rows[0].revision !== expectedRevision) throw new Problem(409, "preference_revision", "Preference revision changed");
    const revision = (BigInt(expectedRevision) + 1n).toString();
    await db.execute(
      `UPDATE user_preferences SET revision=?,state='forgotten',preference_value=NULL,source_id=NULL,updated_at=UTC_TIMESTAMP(6)
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND owner_id=UUID_TO_BIN(?) AND preference_key=?`,
      [revision, ...args(user), user.id, name],
    );
    await recordRestriction(db, {
      tenantId: user.tenantId, workspaceId: user.workspaceId,
      commandId: randomUUID(), kind: "preference_forgotten", subjectId: user.id, objectKey: key, revision,
    });
    return revision;
  });
}

export async function pinPreferences(db: PoolConnection, user: Actor, attemptId: string) {
  await requireCurrentPreferences(db, user, attemptId);
  const [rows] = await db.execute<Preference[]>(
    `SELECT p.preference_key AS preferenceKey,p.revision,p.preference_value AS value
     FROM user_preferences p LEFT JOIN connector_instances c
       ON c.tenant_id=p.tenant_id AND c.workspace_id=p.workspace_id AND c.id=p.source_id
     WHERE p.tenant_id=UUID_TO_BIN(?) AND p.workspace_id=UUID_TO_BIN(?) AND p.owner_id=UUID_TO_BIN(?)
       AND p.state='active' AND (p.source_id IS NULL OR c.state='active')
     ORDER BY p.preference_key LIMIT 32 FOR SHARE`,
    [...args(user), user.id],
  );
  for (const item of rows) {
    await db.execute(
      `INSERT INTO attempt_preference_inputs(tenant_id,workspace_id,attempt_id,owner_id,preference_key,preference_revision)
       VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?)
       ON DUPLICATE KEY UPDATE preference_revision=attempt_preference_inputs.preference_revision`,
      [...args(user), attemptId, user.id, item.preferenceKey, item.revision],
    );
  }
  return rows.map((row) => ({ key: row.preferenceKey.toString("utf8"), revision: row.revision, value: row.value }));
}

export async function requireCurrentPreferences(db: Database, scope: Scope, attemptId: string) {
  const [rows] = await db.execute<Array<RowDataPacket & { invalid: number | string }>>(
    `SELECT (p.state<>'active' OR p.revision<>i.preference_revision OR (p.source_id IS NOT NULL AND c.state<>'active')) AS invalid
     FROM attempt_preference_inputs i
     JOIN user_preferences p ON p.tenant_id=i.tenant_id AND p.workspace_id=i.workspace_id AND p.owner_id=i.owner_id AND p.preference_key=i.preference_key
     LEFT JOIN connector_instances c ON c.tenant_id=p.tenant_id AND c.workspace_id=p.workspace_id AND c.id=p.source_id
     WHERE i.tenant_id=UUID_TO_BIN(?) AND i.workspace_id=UUID_TO_BIN(?) AND i.attempt_id=UUID_TO_BIN(?) FOR SHARE`,
    [...args(scope), attemptId],
  );
  if (rows.some((row) => Number(row.invalid) === 1)) {
    throw new Problem(409, "context_invalidated", "A referenced preference was invalidated");
  }
}
