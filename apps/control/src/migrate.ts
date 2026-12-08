import { createHash } from "node:crypto";
import { readdir, readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import type { RowDataPacket } from "mysql2/promise";
import { mysqlPool } from "./platform/mysql.ts";

interface MigrationRow extends RowDataPacket {
  name: string;
  digest: string;
}

export const initMigration = "001_init.sql";
// SHA-256 of the sorted [name, digest] pairs from the final development schema.
const preInitHistoryDigest = "fb09239f67032a7cf84a10d1cfc4d35fb01c6c1ec4033fa5662e2295bd96dcf6";
const preInitEquivalentSchema = "20f79fe52f0bf8b2bc11f72ebc249322de7e24f48024b8cee0b9ff5da3beba36";

export async function migrate(url: string) {
  const pool = mysqlPool(url, true);
  try {
    const connection = await pool.getConnection();
    try {
      const [lock] = await connection.query<Array<RowDataPacket & { acquired: number | string }>>(
        "SELECT GET_LOCK(CONCAT('super-agent:migrate:', LEFT(SHA2(DATABASE(),256),40)), 20) AS acquired",
      );
      if (Number(lock[0]?.acquired) !== 1) throw new Error("Unable to acquire the migration lock");
      await connection.query(
        "CREATE TABLE IF NOT EXISTS schema_migrations (name VARCHAR(128) PRIMARY KEY, digest CHAR(64) NOT NULL) ENGINE=InnoDB",
      );
      const [rows] = await connection.query<MigrationRow[]>("SELECT name, digest FROM schema_migrations ORDER BY name");
      const applied = new Map(rows.map((row) => [row.name, row.digest]));
      const adoptInit = applied.size > 0 && !applied.has(initMigration);
      if (adoptInit && createHash("sha256").update(JSON.stringify([...applied])).digest("hex") !== preInitHistoryDigest) {
        throw new Error("Cannot adopt the initial schema: the pre-init migration history is incomplete or unrecognized");
      }
      const migrations = new URL("../migrations/", import.meta.url);
      for (const name of (await readdir(migrations)).filter((item) => /^\d{3}_[a-z_]+\.sql$/.test(item)).sort()) {
        const sql = await readFile(new URL(name, migrations), "utf8");
        const digest = createHash("sha256").update(sql).digest("hex");
        if (applied.has(name)) {
          if (applied.get(name) !== digest) throw new Error(`Applied migration changed: ${name}`);
          continue;
        }
        if (adoptInit && name === initMigration) {
          if (digest !== preInitEquivalentSchema) throw new Error("Cannot adopt a changed initial schema on a pre-init database");
        } else {
          await connection.query(sql);
        }
        await connection.execute("INSERT INTO schema_migrations(name, digest) VALUES (?, ?)", [name, digest]);
      }
    } finally {
      // Connection closure releases the advisory lock, including on a partial DDL failure.
      connection.destroy();
    }
  } finally {
    await pool.end();
  }
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  const url = process.env.SUPER_AGENT_MIGRATION_DATABASE_URL ?? process.env.SUPER_AGENT_DATABASE_URL;
  if (!url) throw new Error("Configure SUPER_AGENT_MIGRATION_DATABASE_URL");
  await migrate(url);
}
