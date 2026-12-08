import { createPool } from "mysql2/promise";
import type { Pool, PoolConnection } from "mysql2/promise";
import { setTimeout as sleep } from "node:timers/promises";

export function mysqlPool(connectionUrl: string, forMigrations = false): Pool {
  const url = new URL(connectionUrl);
  if (url.protocol !== "mysql:") throw new Error("Expected a MySQL connection URL");
  const database = decodeURIComponent(url.pathname.slice(1));
  if (!database) throw new Error("MySQL database name is missing");
  const tls = url.searchParams.get("tls");
  if (tls !== null && tls !== "verify") throw new Error("Use tls=verify for verified MySQL TLS");
  return createPool({
    host: url.hostname === "[::1]" ? "::1" : url.hostname,
    port: url.port ? Number(url.port) : 3306,
    user: decodeURIComponent(url.username),
    password: decodeURIComponent(url.password),
    ...(tls ? { ssl: { minVersion: "TLSv1.2", rejectUnauthorized: true, verifyIdentity: true } } : {}),
    database,
    charset: "utf8mb4",
    timezone: "Z",
    dateStrings: true,
    supportBigNumbers: true,
    bigNumberStrings: true,
    connectionLimit: 12,
    waitForConnections: true,
    multipleStatements: forMigrations,
  });
}

function isRetryable(error: unknown) {
  return typeof error === "object" && error !== null && "code" in error
    && (error.code === "ER_LOCK_DEADLOCK" || error.code === "ER_LOCK_WAIT_TIMEOUT");
}

export async function transaction<T>(
  pool: Pool,
  run: (connection: PoolConnection) => Promise<T>,
): Promise<T> {
  for (let retry = 0; ; retry++) {
    const connection = await pool.getConnection();
    try {
      await connection.query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED");
      await connection.beginTransaction();
      const result = await run(connection);
      await connection.commit();
      return result;
    } catch (error) {
      try {
        await connection.rollback();
      } catch {
        connection.destroy();
      }
      if (retry >= 2 || !isRetryable(error)) throw error;
    } finally {
      connection.release();
    }
    await sleep((retry + 1) * 15);
  }
}
