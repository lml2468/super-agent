import { readFile } from "node:fs/promises";
import { z } from "zod";
import { uuidSchema } from "../../../packages/connector-sdk/src/events.ts";
import { mysqlPool } from "./platform/mysql.ts";
import { recoveryConfigSchema } from "./platform/recovery/access.ts";
import { FileRestrictionJournal } from "./platform/recovery/journal.ts";
import { replayRestrictions } from "./platform/recovery/restrictions.ts";

const database = process.env.SUPER_AGENT_RECOVERY_DATABASE_URL;
const configPath = process.env.SUPER_AGENT_RECOVERY_CONTROL_PATH;
const journalPath = process.env.SUPER_AGENT_RECOVERY_JOURNAL_DIR;
const generation = process.env.SUPER_AGENT_PROCESS_GENERATION;
if (!database || !configPath || !journalPath || !generation) throw new Error("Configure the recovery database, control statement, journal and generation");
const scope = z.strictObject({ tenantId: uuidSchema, workspaceId: uuidSchema }).parse({
  tenantId: process.argv[2], workspaceId: process.argv[3],
});
const config = recoveryConfigSchema.parse(JSON.parse(await readFile(configPath, "utf8")));
if (config.generation !== generation || config.open.some((item) => item.tenantId === scope.tenantId && item.workspaceId === scope.workspaceId)) {
  throw new Error("Restriction replay requires every direction in the selected scope to be closed in the recovery generation");
}
const pool = mysqlPool(database);
try {
  const replayed = await replayRestrictions(pool, new FileRestrictionJournal(journalPath), scope);
  console.log(JSON.stringify({ ...scope, generation, replayed }));
} finally {
  await pool.end();
}
