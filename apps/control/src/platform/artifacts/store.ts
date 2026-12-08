import { randomUUID } from "node:crypto";
import type { Pool, PoolConnection, RowDataPacket } from "mysql2/promise";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";
import { transaction } from "../mysql.ts";
import { Problem } from "../problem.ts";
import { LocalArtifacts, sha256 } from "./objects.ts";

interface Artifact extends RowDataPacket {
  state: "uploading" | "staged" | "referenced" | "deleting" | "deleted";
  digest: Buffer;
  bytes: string;
  expiresAt: string;
}

const keys = (scope: Scope) => [scope.tenantId, scope.workspaceId];

async function lockArtifact(db: PoolConnection, scope: Scope, id: string): Promise<Artifact> {
  const [rows] = await db.execute<Artifact[]>(
    `SELECT state,sha256 AS digest,bytes,expires_at AS expiresAt
     FROM artifacts WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) FOR UPDATE`,
    [...keys(scope), id],
  );
  if (!rows[0]) throw new Problem(404, "artifact_missing", "Artifact not found");
  return rows[0];
}

async function expired(db: PoolConnection, row: Artifact): Promise<boolean> {
  const [clock] = await db.query<Array<RowDataPacket & { dbNow: string }>>("SELECT UTC_TIMESTAMP(6) AS dbNow");
  if (!clock[0]) throw new Error("Database time unavailable");
  return row.expiresAt <= clock[0].dbNow;
}

export class ArtifactStore {
  readonly #pool: Pool;
  readonly #objects: LocalArtifacts;

  constructor(pool: Pool, objects: LocalArtifacts) {
    this.#pool = pool;
    this.#objects = objects;
  }

  async reserve(scope: Scope, expected: { sha256: string; bytes: number; uploadMs: number }): Promise<string> {
    if (!/^[0-9a-f]{64}$/.test(expected.sha256) || !Number.isSafeInteger(expected.bytes) || expected.bytes < 0
        || !Number.isSafeInteger(expected.uploadMs) || expected.uploadMs < 1 || expected.uploadMs > 3600_000) {
      throw new Problem(422, "artifact_metadata", "Invalid artifact metadata");
    }
    const id = randomUUID();
    await this.#pool.execute(
      `INSERT INTO artifacts(tenant_id,workspace_id,id,sha256,bytes,state,expires_at)
       VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,'uploading',TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)))`,
      [...keys(scope), id, Buffer.from(expected.sha256, "hex"), expected.bytes, expected.uploadMs * 1000],
    );
    return id;
  }

  async reserveForAttempt(db: PoolConnection, scope: Scope, id: string, attemptId: string, content: Uint8Array) {
    const digest = sha256(content);
    await db.execute(
      `INSERT INTO artifacts(tenant_id,workspace_id,id,sha256,bytes,state,expires_at)
       VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,'uploading',TIMESTAMPADD(HOUR,1,UTC_TIMESTAMP(6)))
       ON DUPLICATE KEY UPDATE id=artifacts.id`,
      [...keys(scope), id, digest, content.byteLength],
    );
    const row = await lockArtifact(db, scope, id);
    if (!row.digest.equals(digest) || Number(row.bytes) !== content.byteLength) {
      throw new Problem(409, "artifact_conflict", "Artifact identity was previously reserved for different content");
    }
    await db.execute(
      `INSERT INTO attempt_artifacts(tenant_id,workspace_id,artifact_id,attempt_id)
       VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?))
       ON DUPLICATE KEY UPDATE artifact_id=attempt_artifacts.artifact_id`,
      [...keys(scope), id, attemptId],
    );
    await this.requireAttempt(db, scope, id, attemptId);
  }

  async requireAttempt(db: PoolConnection, scope: Scope, id: string, attemptId: string) {
    const [rows] = await db.execute<RowDataPacket[]>(
      `SELECT artifact_id FROM attempt_artifacts WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)
       AND artifact_id=UUID_TO_BIN(?) AND attempt_id=UUID_TO_BIN(?) FOR SHARE`,
      [...keys(scope), id, attemptId],
    );
    if (!rows[0]) throw new Problem(404, "artifact_missing", "Artifact not found");
  }

  async store(scope: Scope, id: string, content: Uint8Array) {
    const digest = sha256(content);
    await transaction(this.#pool, async (db) => {
      const row = await lockArtifact(db, scope, id);
      if (row.state !== "uploading" && row.state !== "staged") throw new Problem(409, "artifact_closed", "Artifact upload is closed");
      if (await expired(db, row) || Number(row.bytes) !== content.byteLength || !row.digest.equals(digest)) {
        throw new Problem(409, "artifact_mismatch", "Artifact upload expired or failed content validation");
      }
    });
    await this.#objects.put(scope, id, content, digest);
    const usable = await transaction(this.#pool, async (db) => {
      const row = await lockArtifact(db, scope, id);
      if (row.state === "staged" || row.state === "referenced") return true;
      if (row.state !== "uploading" || await expired(db, row)) return false;
      await db.execute(
        "UPDATE artifacts SET state='staged' WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)",
        [...keys(scope), id],
      );
      return true;
    });
    if (!usable) {
      await this.#objects.remove(scope, id);
      throw new Problem(409, "artifact_closed", "Artifact reservation closed before publication");
    }
    return { id, sha256: digest.toString("hex") };
  }

  async attach(db: PoolConnection, scope: Scope, id: string, referenceId: string) {
    const row = await lockArtifact(db, scope, id);
    if (row.state !== "referenced" && (row.state !== "staged" || await expired(db, row))) {
      throw new Problem(409, "artifact_not_staged", "Artifact is not ready for a reference");
    }
    await db.execute(
      `INSERT INTO artifact_references(tenant_id,workspace_id,artifact_id,reference_id,recorded_at)
       VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UTC_TIMESTAMP(6))
       ON DUPLICATE KEY UPDATE reference_id=artifact_references.reference_id`,
      [...keys(scope), id, referenceId],
    );
    await db.execute(
      "UPDATE artifacts SET state='referenced' WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)",
      [...keys(scope), id],
    );
  }

  async collectOne(scope: Scope): Promise<boolean> {
    const id = await transaction(this.#pool, async (db) => {
      const [rows] = await db.execute<Array<RowDataPacket & { id: string }>>(
        `SELECT BIN_TO_UUID(id) AS id FROM artifacts
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)
           AND state IN ('uploading','staged','deleting') AND expires_at<=UTC_TIMESTAMP(6)
           AND (retained_until IS NULL OR retained_until<=UTC_TIMESTAMP(6))
         ORDER BY expires_at,id LIMIT 1 FOR UPDATE SKIP LOCKED`,
        keys(scope),
      );
      const candidate = rows[0];
      if (!candidate) return;
      await db.execute(
        "UPDATE artifacts SET state='deleting' WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)",
        [...keys(scope), candidate.id],
      );
      return candidate.id;
    });
    if (!id) return false;
    await this.#objects.remove(scope, id);
    await this.#pool.execute(
      "UPDATE artifacts SET state='deleted' WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) AND state='deleting'",
      [...keys(scope), id],
    );
    return true;
  }

  async readVerified(scope: Scope, id: string, db?: PoolConnection) {
    const row = db ? await lockArtifact(db, scope, id) : await transaction(this.#pool, (conn) => lockArtifact(conn, scope, id));
    if (row.state !== "referenced") throw new Problem(404, "artifact_missing", "Artifact not found");
    const content = await this.#objects.get(scope, id);
    if (!sha256(content).equals(row.digest)) throw new Error("Artifact checksum mismatch");
    return content;
  }

  async removeLateVersion(scope: Scope, id: string): Promise<boolean> {
    const row = await transaction(this.#pool, async (db) => lockArtifact(db, scope, id));
    if (row.state !== "deleted") return false;
    // Tombstone identity is never reusable, so a late object can never acquire a reference.
    await this.#objects.remove(scope, id);
    return true;
  }
}
