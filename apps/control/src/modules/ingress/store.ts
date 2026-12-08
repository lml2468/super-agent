import { randomUUID } from "node:crypto";
import type { Pool, PoolConnection, RowDataPacket } from "mysql2/promise";
import { eventDocument } from "../../../../../packages/connector-sdk/src/events.ts";
import type { IntakeReceipt, Json, SourceEvent } from "../../../../../packages/connector-sdk/src/events.ts";
import type { Scope, WorkClaim } from "../../../../../packages/internal-protocol/src/identity.ts";
import { canonicalJson, hashJson } from "../../platform/digest.ts";
import { transaction } from "../../platform/mysql.ts";
import { Problem } from "../../platform/problem.ts";
import { recordRestriction } from "../../platform/recovery/restrictions.ts";
import { connectorManifestSchema } from "../../../../../packages/connector-sdk/src/manifest.ts";
import type { ConnectorManifest } from "../../../../../packages/connector-sdk/src/manifest.ts";

type Queue = WorkClaim["queue"];

interface EventIdentity extends RowDataPacket {
  id: string;
  digest: Buffer;
}

interface ConnectorRow extends RowDataPacket {
  state: "active" | "paused" | "revoked";
  revision: string;
}

interface WorkRow extends RowDataPacket {
  id: string;
  eventId: string;
  claimId: string | null;
  status: "pending" | "claimed" | "done";
}

interface DecisionRow extends RowDataPacket {
  disposition: string;
  document: Json;
}

export interface EventDecision {
  disposition: string;
  document: Json;
}

export class IngressStore {
  readonly #pool: Pool;

  constructor(pool: Pool) {
    this.#pool = pool;
  }

  async register(scope: Scope, connectorId: string, name: string, declaration?: ConnectorManifest): Promise<void> {
    const keys = [scope.tenantId, scope.workspaceId, connectorId];
    const manifest = declaration === undefined ? undefined : connectorManifestSchema.parse(declaration);
    await transaction(this.#pool, async (db) => {
      await db.execute(
        `INSERT INTO connector_instances(tenant_id,workspace_id,id,name,state)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,'active') ON DUPLICATE KEY UPDATE id=connector_instances.id`,
        [...keys, name],
      );
      const [state] = await db.execute<Array<ConnectorRow & { name: string }>>(
        `SELECT name,state FROM connector_instances WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`, keys,
      );
      if (state[0]?.state !== "active" || state[0].name !== name) {
        throw new Problem(409, "connector_conflict", "Connector identity is already bound");
      }
      if (!manifest) return;
      const digest = hashJson(manifest);
      await db.execute(
        `INSERT INTO connector_manifests(tenant_id,workspace_id,connector_id,manifest,digest)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?) ON DUPLICATE KEY UPDATE digest=connector_manifests.digest`,
        [...keys, canonicalJson(manifest), digest],
      );
      const [rows] = await db.execute<Array<RowDataPacket & { digest: Buffer }>>(
        `SELECT digest FROM connector_manifests WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND connector_id=UUID_TO_BIN(?)`, keys,
      );
      if (!rows[0]?.digest.equals(digest)) throw new Problem(409, "connector_manifest_conflict", "Connector manifest is already bound");
    });
  }

  async disconnect(scope: Scope, connectorId: string): Promise<string> {
    return transaction(this.#pool, async (db) => {
      const keys = [scope.tenantId, scope.workspaceId, connectorId];
      const [rows] = await db.execute<ConnectorRow[]>(
        `SELECT state,revision FROM connector_instances
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) FOR UPDATE`,
        keys,
      );
      const connector = rows[0];
      if (!connector) throw new Problem(404, "connector_not_found", "Connector not found");
      if (connector.state === "revoked") return connector.revision;
      const revision = (BigInt(connector.revision) + 1n).toString();
      await db.execute(
        `UPDATE connector_instances SET state='revoked',revision=?
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [revision, ...keys],
      );
      await recordRestriction(db, {
        tenantId: scope.tenantId, workspaceId: scope.workspaceId,
        commandId: randomUUID(), kind: "connector_disconnected",
        subjectId: connectorId, objectKey: "", revision,
      });
      return revision;
    });
  }

  async accept(scope: Scope, connectorId: string, event: SourceEvent): Promise<IntakeReceipt> {
    return transaction(this.#pool, (db) => this.acceptInTransaction(db, scope, connectorId, event));
  }

  async acceptInTransaction(
    db: PoolConnection, scope: Scope, connectorId: string, event: SourceEvent,
  ): Promise<IntakeReceipt> {
    const { tenantId, workspaceId } = scope;
    const document = eventDocument(event);
    const digest = hashJson(document);
    const externalId = Buffer.from(event.externalId);
    const revision = Buffer.from(event.revision ?? "");
    const newId = randomUUID();

    const [connectorRows] = await db.execute<Array<ConnectorRow & { manifest: ConnectorManifest | null }>>(
      `SELECT c.state,m.manifest FROM connector_instances c LEFT JOIN connector_manifests m
       ON m.tenant_id=c.tenant_id AND m.workspace_id=c.workspace_id AND m.connector_id=c.id
       WHERE c.tenant_id=UUID_TO_BIN(?) AND c.workspace_id=UUID_TO_BIN(?) AND c.id=UUID_TO_BIN(?) FOR SHARE`,
      [tenantId, workspaceId, connectorId],
    );
    const connector = connectorRows[0];
    if (!connector) throw new Problem(404, "connector_not_found", "Connector not found");
    if (connector.state !== "active") throw new Problem(403, "connector_disabled", "Connector is disabled");
    if (connector.manifest && !connector.manifest.inputs.some(({ type, version }) => type === event.type && version === event.schemaVersion)) {
      throw new Problem(422, "event_not_declared", "Event type or schema version is outside the manifest");
    }

    await db.execute(
      `INSERT INTO ingress_events(tenant_id, workspace_id, id, connector_id, external_id,
        source_revision, digest, event_type, schema_version, event_document, accepted_at)
       VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,?,?,?,?,UTC_TIMESTAMP(6))
       ON DUPLICATE KEY UPDATE id=ingress_events.id`,
      [tenantId, workspaceId, newId, connectorId, externalId, revision, digest,
        event.type, event.schemaVersion, canonicalJson(document)],
    );
    const [rows] = await db.execute<EventIdentity[]>(
      `SELECT BIN_TO_UUID(id) AS id,digest FROM ingress_events
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)
         AND connector_id=UUID_TO_BIN(?) AND external_id=? AND source_revision=?`,
      [tenantId, workspaceId, connectorId, externalId, revision],
    );
    const accepted = rows[0];
    if (!accepted) throw new Error("Event identity disappeared inside the acceptance transaction");
    if (!accepted.digest.equals(digest)) {
      throw new Problem(409, "event_key_conflict", "Event identity was previously accepted with different content");
    }
    if (accepted.id === newId) {
      await db.execute(
        `INSERT INTO event_work(tenant_id,workspace_id,id,queue_name,event_id,available_at)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),'attention',UUID_TO_BIN(?),UTC_TIMESTAMP(6)),
               (UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),'routing',UUID_TO_BIN(?),UTC_TIMESTAMP(6))`,
        [tenantId, workspaceId, randomUUID(), newId, tenantId, workspaceId, randomUUID(), newId],
      );
    }
    return { eventId: accepted.id };
  }

  async claim(scope: Scope, queue: Queue, leaseMs = 30_000): Promise<WorkClaim | undefined> {
    if (!Number.isInteger(leaseMs) || leaseMs < 1 || leaseMs > 300_000) {
      throw new RangeError("Invalid event work lease");
    }
    const { tenantId, workspaceId } = scope;
    return transaction(this.#pool, async (db) => {
      const [expired] = await db.execute<WorkRow[]>(
        `SELECT BIN_TO_UUID(id) AS id,BIN_TO_UUID(event_id) AS eventId FROM event_work
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND queue_name=?
           AND status='claimed' AND claim_until<=UTC_TIMESTAMP(6)
         ORDER BY claim_until,id LIMIT 1 FOR UPDATE SKIP LOCKED`,
        [tenantId, workspaceId, queue],
      );
      let candidate = expired[0];
      if (!candidate) {
        const [ready] = await db.execute<WorkRow[]>(
          `SELECT BIN_TO_UUID(id) AS id,BIN_TO_UUID(event_id) AS eventId FROM event_work
           WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND queue_name=?
             AND status='pending' AND available_at<=UTC_TIMESTAMP(6)
           ORDER BY available_at,id LIMIT 1 FOR UPDATE SKIP LOCKED`,
          [tenantId, workspaceId, queue],
        );
        candidate = ready[0];
      }
      if (!candidate) return undefined;
      const claimId = randomUUID();
      await db.execute(
        `UPDATE event_work SET status='claimed',claim_id=UUID_TO_BIN(?),
           claim_until=TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)),attempts=attempts+1
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [claimId, leaseMs * 1000, tenantId, workspaceId, candidate.id],
      );
      return { id: candidate.id, claimId, queue, eventId: candidate.eventId };
    });
  }

  async complete(scope: Scope, claim: WorkClaim, disposition: string, document: Json): Promise<void> {
    const expected = { disposition, document };
    await this.process(scope, claim, async () => expected, expected);
  }

  async process(
    scope: Scope,
    claim: WorkClaim,
    decide: (db: PoolConnection) => Promise<EventDecision>,
    expected?: EventDecision,
  ): Promise<void> {
    const { tenantId, workspaceId } = scope;
    await transaction(this.#pool, async (db) => {
      const [rows] = await db.execute<WorkRow[]>(
        `SELECT BIN_TO_UUID(event_id) AS eventId, BIN_TO_UUID(claim_id) AS claimId,status
         FROM event_work
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)
           AND queue_name=? FOR UPDATE`,
        [tenantId, workspaceId, claim.id, claim.queue],
      );
      const row = rows[0];
      if (!row || row.eventId !== claim.eventId || row.claimId !== claim.claimId) {
        throw new Problem(409, "stale_claim", "Work claim is no longer current");
      }
      if (row.status === "done") {
        if (!expected) return;
        const [decisions] = await db.execute<DecisionRow[]>(
          `SELECT disposition,decision_document AS document FROM event_decisions
           WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND queue_name=? AND event_id=UUID_TO_BIN(?)`,
          [tenantId, workspaceId, claim.queue, claim.eventId],
        );
        const previous = decisions[0];
        if (previous?.disposition === expected.disposition
          && canonicalJson(previous.document) === canonicalJson(expected.document)) return;
        throw new Problem(409, "decision_conflict", "Work was completed with a different decision");
      }
      const [leases] = await db.execute<Array<RowDataPacket & { live: number | string }>>(
        `SELECT claim_until>UTC_TIMESTAMP(6) AS live FROM event_work
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [tenantId, workspaceId, claim.id],
      );
      if (row.status !== "claimed" || Number(leases[0]?.live) !== 1) {
        throw new Problem(409, "stale_claim", "Work claim expired");
      }
      const { disposition, document } = await decide(db);
      await db.execute(
        `INSERT INTO event_decisions(tenant_id,workspace_id,queue_name,event_id,disposition,decision_document,decided_at)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),?,UUID_TO_BIN(?),?,?,UTC_TIMESTAMP(6))`,
        [tenantId, workspaceId, claim.queue, claim.eventId, disposition, canonicalJson(document)],
      );
      await db.execute(
        `UPDATE event_work SET status='done',completed_at=UTC_TIMESTAMP(6),claim_until=NULL
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [tenantId, workspaceId, claim.id],
      );
    });
  }
}
