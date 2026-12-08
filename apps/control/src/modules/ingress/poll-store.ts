import { randomUUID } from "node:crypto";
import type { Pool, PoolConnection, RowDataPacket } from "mysql2/promise";
import { pollBatchSchema, streamKeySchema } from "../../../../../packages/connector-sdk/src/polling.ts";
import type { CursorPosition, PollBatch, PollGrant, PollReceipt } from "../../../../../packages/connector-sdk/src/polling.ts";
import { eventDocument } from "../../../../../packages/connector-sdk/src/events.ts";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";
import { canonicalJson, hashJson } from "../../platform/digest.ts";
import { transaction } from "../../platform/mysql.ts";
import { Problem } from "../../platform/problem.ts";
import type { IngressStore } from "./store.ts";

interface Stream extends RowDataPacket {
  generation: string;
  revision: string;
  cursorValue: Buffer | null;
  lease: string | null;
  expires: string | null;
}

const ids = (scope: Scope, connectorId: string) => [scope.tenantId, scope.workspaceId, connectorId];
const cursorText = (cursor: Buffer | null) => cursor === null ? null : cursor.toString("utf8");

async function verifySource(db: PoolConnection, scope: Scope, connectorId: string) {
  const [rows] = await db.execute<Array<RowDataPacket & { state: string }>>(
    "SELECT state FROM connector_instances WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) FOR SHARE",
    ids(scope, connectorId),
  );
  if (rows[0]?.state !== "active") throw new Problem(404, "connector_not_found", "Active connector not found");
}

async function lockStream(db: PoolConnection, scope: Scope, connectorId: string, stream: string): Promise<Stream> {
  const [rows] = await db.execute<Stream[]>(
    `SELECT generation,revision,cursor_value AS cursorValue,BIN_TO_UUID(lease_id) AS lease,lease_until AS expires
     FROM connector_streams WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)
       AND connector_id=UUID_TO_BIN(?) AND stream_key=? FOR UPDATE`,
    [...ids(scope, connectorId), Buffer.from(stream)],
  );
  if (!rows[0]) throw new Problem(404, "stream_missing", "Poll stream not found");
  return rows[0];
}

async function now(db: PoolConnection) {
  const [rows] = await db.query<Array<RowDataPacket & { dbNow: string }>>("SELECT UTC_TIMESTAMP(6) AS dbNow");
  if (!rows[0]) throw new Error("Database time unavailable");
  return rows[0].dbNow;
}

export class PollStore {
  readonly #pool: Pool;
  readonly #ingress: Pick<IngressStore, "acceptInTransaction">;

  constructor(pool: Pool, ingress: Pick<IngressStore, "acceptInTransaction">) {
    this.#pool = pool;
    this.#ingress = ingress;
  }

  async register(scope: Scope, connectorId: string, key: string) {
    const stream = streamKeySchema.parse(key);
    await this.#pool.execute(
      `INSERT INTO connector_streams(tenant_id,workspace_id,connector_id,stream_key,generation,revision)
       VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,1,0)
       ON DUPLICATE KEY UPDATE stream_key=connector_streams.stream_key`,
      [...ids(scope, connectorId), Buffer.from(stream)],
    );
  }

  async acquire(scope: Scope, connectorId: string, key: string): Promise<PollGrant> {
    const stream = streamKeySchema.parse(key);
    return transaction(this.#pool, async (db) => {
      await verifySource(db, scope, connectorId);
      const state = await lockStream(db, scope, connectorId, stream);
      if (state.expires && state.expires > await now(db)) {
        throw new Problem(409, "poll_already_claimed", "A poll lease is active");
      }
      const lease = randomUUID();
      await db.execute(
        `UPDATE connector_streams SET lease_id=UUID_TO_BIN(?),lease_until=TIMESTAMPADD(SECOND,30,UTC_TIMESTAMP(6))
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND connector_id=UUID_TO_BIN(?) AND stream_key=?`,
        [lease, ...ids(scope, connectorId), Buffer.from(stream)],
      );
      return { stream, lease, position: { generation: state.generation, revision: state.revision, cursor: cursorText(state.cursorValue) } };
    });
  }

  async acceptBatch(scope: Scope, connectorId: string, input: PollBatch): Promise<PollReceipt> {
    const batch = pollBatchSchema.parse(input);
    const digest = hashJson({
      expected: batch.expected,
      nextCursor: batch.nextCursor,
      events: batch.events.map(eventDocument),
    });
    const stream = Buffer.from(batch.stream);
    return transaction(this.#pool, async (db) => {
      await verifySource(db, scope, connectorId);
      const state = await lockStream(db, scope, connectorId, batch.stream);
      const [receipts] = await db.execute<Array<RowDataPacket & { digest: Buffer; receipt: PollReceipt }>>(
        `SELECT digest,receipt FROM poll_batches WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)
         AND connector_id=UUID_TO_BIN(?) AND stream_key=? AND generation=? AND batch_id=UUID_TO_BIN(?)`,
        [...ids(scope, connectorId), stream, batch.expected.generation, batch.batchId],
      );
      if (receipts[0]) {
        if (receipts[0].digest.equals(digest)) return receipts[0].receipt;
        throw new Problem(409, "poll_batch_conflict", "Batch ID already accepted with different input");
      }
      if (!state.expires || state.expires <= await now(db) || state.lease !== batch.lease
          || state.generation !== batch.expected.generation || state.revision !== batch.expected.revision
          || cursorText(state.cursorValue) !== batch.expected.cursor) {
        throw new Problem(409, "poll_stale", "Poll lease or cursor revision is stale");
      }
      const eventIds = [];
      for (const event of batch.events) {
        const result = await this.#ingress.acceptInTransaction(db, scope, connectorId, event);
        eventIds.push(result.eventId);
      }
      const position: CursorPosition = {
        generation: state.generation,
        revision: (BigInt(state.revision) + 1n).toString(),
        cursor: batch.nextCursor,
      };
      const receipt = { eventIds, position };
      await db.execute(
        `UPDATE connector_streams SET revision=?,cursor_value=?
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND connector_id=UUID_TO_BIN(?) AND stream_key=?`,
        [position.revision, position.cursor === null ? null : Buffer.from(position.cursor), ...ids(scope, connectorId), stream],
      );
      await db.execute(
        `INSERT INTO poll_batches(tenant_id,workspace_id,connector_id,stream_key,generation,batch_id,digest,receipt)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,UUID_TO_BIN(?),?,?)`,
        [...ids(scope, connectorId), stream, state.generation, batch.batchId, digest, canonicalJson(receipt)],
      );
      return receipt;
    });
  }

  async reset(scope: Scope, connectorId: string, key: string): Promise<void> {
    const stream = streamKeySchema.parse(key);
    await transaction(this.#pool, async (db) => {
      await verifySource(db, scope, connectorId);
      await lockStream(db, scope, connectorId, stream);
      await db.execute(
        `UPDATE connector_streams SET generation=generation+1,revision=0,cursor_value=NULL,lease_id=NULL,lease_until=NULL
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND connector_id=UUID_TO_BIN(?) AND stream_key=?`,
        [...ids(scope, connectorId), Buffer.from(stream)],
      );
    });
  }
}
