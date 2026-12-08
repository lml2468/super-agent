import { randomUUID } from "node:crypto";
import type { KeyObject } from "node:crypto";
import type { Pool, PoolConnection, RowDataPacket } from "mysql2/promise";
import type { EffectCapability, EffectExecutionPort, EffectObservation, ExecutorIdentity, Publication, RetryAuthorization } from "../../../../../packages/internal-protocol/src/effects.ts";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";
import type { Json } from "../../../../../packages/connector-sdk/src/events.ts";
import { canonicalJson, hashJson } from "../../platform/digest.ts";
import { transaction } from "../../platform/mysql.ts";
import { Problem } from "../../platform/problem.ts";
import { recordRestriction } from "../../platform/recovery/restrictions.ts";
import type { ConnectorManifest } from "../../../../../packages/connector-sdk/src/manifest.ts";
import type { OutboundPolicy } from "./policy.ts";
import { applyObservation } from "./observations.ts";
import { authorizeProviderRetry } from "./retry-proof.ts";
import { requireCurrentPreferences } from "../memory/preferences.ts";

interface Output extends RowDataPacket {
  ticketId: string;
  attemptId: string;
  digest: Buffer;
  document: Json;
  verdict: "accepted" | "needs_revision" | null;
}

interface Permission extends RowDataPacket {
  id: string;
  connectorId: string;
  capability: string;
  version: number;
  target: Buffer;
  revision: string;
  active: number | string;
  state: "active" | "revoked";
}

interface Action extends RowDataPacket {
  id: string;
  ticketId: string;
  outputId: string;
  permissionId: string;
  permissionRevision: string;
  digest: Buffer;
  executionId: string | null;
  actorId: string | null;
  state: "proposed" | "ready" | "dispatching" | "blocked" | "succeeded" | "failed" | "unknown";
  effect: "none" | "applied" | "unknown";
  conflict: number | string;
  expiresAt: string;
  slot: Buffer;
}

interface Dispatch extends RowDataPacket {
  id: string;
  generation: string;
  consumedAt: string | null;
  validUntil: string;
  issuedAt: string;
}

interface RetryDispatch extends Dispatch {
  authorization: RetryAuthorization;
}

const args = (scope: Scope) => [scope.tenantId, scope.workspaceId];
const problem = (code: string, message: string) => new Problem(409, code, message);

async function now(db: PoolConnection) {
  const [rows] = await db.query<Array<RowDataPacket & { now: string }>>("SELECT UTC_TIMESTAMP(6) AS now");
  if (!rows[0]) throw new Error("Database time unavailable");
  return rows[0].now;
}

async function readPermission(db: PoolConnection, scope: Scope, id: string): Promise<Permission | undefined> {
  const [rows] = await db.execute<Permission[]>(
    `SELECT BIN_TO_UUID(p.id) AS id,BIN_TO_UUID(p.connector_id) AS connectorId,
            p.capability,p.capability_version AS version,p.target_key AS target,p.revision,p.state,
            (p.state='active' AND c.state='active') AS active
     FROM effect_permissions p JOIN connector_instances c
       ON c.tenant_id=p.tenant_id AND c.workspace_id=p.workspace_id AND c.id=p.connector_id
     WHERE p.tenant_id=UUID_TO_BIN(?) AND p.workspace_id=UUID_TO_BIN(?) AND p.id=UUID_TO_BIN(?) FOR UPDATE`,
    [...args(scope), id],
  );
  return rows[0];
}

async function ticketOwner(db: PoolConnection, scope: Scope, ticketId: string): Promise<string | undefined> {
  const [rows] = await db.execute<Array<RowDataPacket & { ownerId: string; active: number | string }>>(
    `SELECT BIN_TO_UUID(t.owner_id) AS ownerId,(t.state='open' AND m.state='active' AND c.state='active') AS active
     FROM tickets t JOIN ticket_mandates m
       ON m.tenant_id=t.tenant_id AND m.workspace_id=t.workspace_id AND m.ticket_id=t.id
     JOIN ingress_events e ON e.tenant_id=t.tenant_id AND e.workspace_id=t.workspace_id AND e.id=t.first_event_id
     JOIN connector_instances c ON c.tenant_id=e.tenant_id AND c.workspace_id=e.workspace_id AND c.id=e.connector_id
     WHERE t.tenant_id=UUID_TO_BIN(?) AND t.workspace_id=UUID_TO_BIN(?) AND t.id=UUID_TO_BIN(?) FOR UPDATE`,
    [...args(scope), ticketId],
  );
  return Number(rows[0]?.active) === 1 ? rows[0]?.ownerId : undefined;
}

async function readOutput(db: Pool | PoolConnection, scope: Scope, id: string): Promise<Output | undefined> {
  const [rows] = await db.execute<Output[]>(
    `SELECT BIN_TO_UUID(o.ticket_id) AS ticketId,BIN_TO_UUID(o.attempt_id) AS attemptId,o.digest,o.document,
            (SELECT v.verdict FROM output_verdicts v WHERE v.tenant_id=o.tenant_id AND v.workspace_id=o.workspace_id AND v.output_id=o.id
             ORDER BY v.recorded_at DESC,v.verification_id DESC LIMIT 1) AS verdict
     FROM ticket_outputs o
     WHERE o.tenant_id=UUID_TO_BIN(?) AND o.workspace_id=UUID_TO_BIN(?) AND o.id=UUID_TO_BIN(?)`,
    [...args(scope), id],
  );
  return rows[0];
}

async function readAction(db: Pool | PoolConnection, scope: Scope, id: string, lock = false): Promise<Action | undefined> {
  const [rows] = await db.execute<Action[]>(
    `SELECT BIN_TO_UUID(id) AS id,BIN_TO_UUID(ticket_id) AS ticketId,BIN_TO_UUID(output_id) AS outputId,
            BIN_TO_UUID(permission_id) AS permissionId,permission_revision AS permissionRevision,
            approval_digest AS digest,BIN_TO_UUID(execution_id) AS executionId,BIN_TO_UUID(approval_actor_id) AS actorId,
            state,effect,evidence_conflict AS conflict,expires_at AS expiresAt,slot_key AS slot FROM ticket_actions
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)${lock ? " FOR UPDATE" : ""}`,
    [...args(scope), id],
  );
  return rows[0];
}

async function readDispatch(db: PoolConnection, scope: Scope, actionId: string): Promise<Dispatch | undefined> {
  const [rows] = await db.execute<Dispatch[]>(
    `SELECT BIN_TO_UUID(id) AS id,recovery_generation AS generation,valid_until AS validUntil,consumed_at AS consumedAt,issued_at AS issuedAt
     FROM action_dispatches
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND action_id=UUID_TO_BIN(?) FOR UPDATE`,
    [...args(scope), actionId],
  );
  return rows[0];
}

async function readRetry(db: PoolConnection, scope: Scope, actionId: string): Promise<RetryDispatch | undefined> {
  const [rows] = await db.execute<RetryDispatch[]>(
    `SELECT BIN_TO_UUID(id) AS id,recovery_generation AS generation,valid_until AS validUntil,
            consumed_at AS consumedAt,authorization
     FROM action_retry_permits
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND action_id=UUID_TO_BIN(?) FOR UPDATE`,
    [...args(scope), actionId],
  );
  return rows[0];
}

export class EffectStore implements EffectExecutionPort {
  readonly #pool: Pool;
  readonly #policy: OutboundPolicy;

  constructor(pool: Pool, policy: OutboundPolicy) {
    this.#pool = pool;
    this.#policy = policy;
  }

  async allow(scope: Scope, effect: EffectCapability): Promise<string> {
    if (!effect.target || Buffer.byteLength(effect.target) > 255) throw new RangeError("Target exceeds the permission limit");
    const id = randomUUID();
    await transaction(this.#pool, async (db) => {
      const [sources] = await db.execute<Array<RowDataPacket & { manifest: ConnectorManifest | null }>>(
        `SELECT m.manifest FROM connector_instances c LEFT JOIN connector_manifests m
           ON m.tenant_id=c.tenant_id AND m.workspace_id=c.workspace_id AND m.connector_id=c.id
         WHERE c.tenant_id=UUID_TO_BIN(?) AND c.workspace_id=UUID_TO_BIN(?) AND c.id=UUID_TO_BIN(?) AND c.state='active' FOR SHARE`,
        [...args(scope), effect.connectorId],
      );
      if (!sources[0]) throw new Problem(404, "connector_not_found", "Active connector not found");
      if (sources[0].manifest && !sources[0].manifest.effects.some(({ capability, version }) => capability === effect.capability && version === effect.version)) {
        throw new Problem(422, "capability_not_declared", "Effect capability is outside the connector manifest");
      }
      await db.execute(
        `INSERT INTO effect_permissions(tenant_id,workspace_id,id,connector_id,capability,capability_version,target_key,state,revision)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,?,'active',1)`,
        [...args(scope), id, effect.connectorId, effect.capability, effect.version, Buffer.from(effect.target)],
      );
    });
    return id;
  }

  async revoke(scope: Scope, id: string): Promise<void> {
    await transaction(this.#pool, async (db) => {
      const permission = await readPermission(db, scope, id);
      if (!permission) throw new Problem(404, "permission_missing", "Effect permission not found");
      if (permission.state === "revoked") return;
      await db.execute(
        `UPDATE effect_permissions SET revision=revision+1,state='revoked'
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) AND state='active'`,
        [...args(scope), id],
      );
      await recordRestriction(db, {
        tenantId: scope.tenantId, workspaceId: scope.workspaceId,
        commandId: randomUUID(), kind: "effect_revoked", subjectId: id,
        objectKey: "", revision: (BigInt(permission.revision) + 1n).toString(),
      });
    });
  }

  async propose(
    actor: Scope & { id: string },
    input: { outputId: string; permissionId: string; slot: string; expiresAt: string },
  ): Promise<{ actionId: string; digest: string }> {
    const date = new Date(input.expiresAt);
    if (!input.slot || Buffer.byteLength(input.slot) > 160 || !Number.isFinite(date.getTime())) {
      throw new Problem(422, "invalid_proposal", "Invalid proposal slot or expiry");
    }
    const output = await readOutput(this.#pool, actor, input.outputId);
    if (!output) throw new Problem(404, "output_missing", "Output not found");
    const expiresAt = date.toISOString().replace("T", " ").slice(0, -1) + "000";
    return transaction(this.#pool, async (db) => {
      const permission = await readPermission(db, actor, input.permissionId);
      if (!permission || Number(permission.active) !== 1) throw problem("permission_revoked", "No current effect permission");
      if (await ticketOwner(db, actor, output.ticketId) !== actor.id) throw new Problem(404, "output_missing", "Output not found");
      const approvedOutput = await readOutput(db, actor, input.outputId);
      if (approvedOutput?.verdict !== "accepted") throw problem("output_unverified", "Exact output has not passed verification");
      await requireCurrentPreferences(db, actor, approvedOutput.attemptId);
      const digest = hashJson({
        ticketId: output.ticketId, output: input.outputId, outputDigest: output.digest.toString("hex"),
        permission: permission.id, permissionRevision: String(permission.revision), connector: permission.connectorId,
        capability: permission.capability, version: permission.version, target: permission.target.toString("utf8"),
        slot: input.slot, expiresAt,
      });
      const [slots] = await db.execute<Array<RowDataPacket & { id: string; digest: Buffer }>>(
        `SELECT BIN_TO_UUID(id) AS id,approval_digest AS digest FROM ticket_actions
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND ticket_id=UUID_TO_BIN(?) AND slot_key=? FOR UPDATE`,
        [...args(actor), output.ticketId, Buffer.from(input.slot)],
      );
      if (slots[0]) {
        if (slots[0].digest.equals(digest)) return { actionId: slots[0].id, digest: digest.toString("hex") };
        throw problem("proposal_conflict", "This slot already has a different immutable proposal");
      }
      if (expiresAt <= await now(db)) throw problem("expired_proposal", "Proposal deadline already elapsed");
      const actionId = randomUUID();
      await db.execute(
        `INSERT INTO ticket_actions(tenant_id,workspace_id,id,ticket_id,output_id,permission_id,
           permission_revision,slot_key,proposal_revision,approval_digest,expires_at,state)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,1,?,?,'proposed')`,
        [...args(actor), actionId, output.ticketId, input.outputId, input.permissionId, permission.revision, Buffer.from(input.slot), digest, expiresAt],
      );
      return { actionId, digest: digest.toString("hex") };
    });
  }

  async approve(actor: Scope & { id: string }, actionId: string, digest: string): Promise<string> {
    const pointer = await this.#requiredAction(actor, actionId);
    return transaction(this.#pool, async (db) => {
      const permission = await readPermission(db, actor, pointer.permissionId);
      if (await ticketOwner(db, actor, pointer.ticketId) !== actor.id) throw new Problem(404, "action_missing", "Action not found");
      const action = await readAction(db, actor, actionId, true);
      if (!action || action.digest.toString("hex") !== digest) throw problem("approval_digest", "Approval does not match the proposal");
      if (action.executionId && action.actorId === actor.id) return action.executionId;
      if (action.state !== "proposed" || action.expiresAt <= await now(db) || !permission
          || Number(permission.active) !== 1 || permission.revision !== action.permissionRevision) {
        throw problem("approval_invalid", "Approval is expired or permission was withdrawn");
      }
      const executionId = randomUUID();
      await db.execute(
        `UPDATE ticket_actions SET approval_actor_id=UUID_TO_BIN(?),execution_id=UUID_TO_BIN(?),state='ready'
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [actor.id, executionId, ...args(actor), actionId],
      );
      return executionId;
    });
  }

  async status(actor: Scope & { id: string }, actionId: string) {
    const pointer = await this.#requiredAction(actor, actionId);
    return transaction(this.#pool, async (db) => {
      const permission = await readPermission(db, actor, pointer.permissionId);
      if (!permission || await ticketOwner(db, actor, pointer.ticketId) !== actor.id) {
        throw new Problem(404, "action_missing", "Action not found");
      }
      const current = await readAction(db, actor, actionId, true);
      if (!current) throw new Problem(404, "action_missing", "Action not found");
      const output = await readOutput(db, actor, current.outputId);
      if (output) await requireCurrentPreferences(db, actor, output.attemptId);
      return {
        actionId, executionId: current.executionId, state: current.state, effect: current.effect,
        hasConflictingEvidence: Number(current.conflict) === 1, proposalDigest: current.digest.toString("hex"),
        expiresAt: current.expiresAt, capability: permission.capability, capabilityVersion: permission.version,
        destination: permission.target.toString("utf8"), output: output?.document ?? null,
      };
    });
  }

  async commitDispatch(scope: Scope, actionId: string): Promise<string | undefined> {
    const generation = await this.#policy.generation(scope);
    const pointer = await this.#requiredAction(scope, actionId);
    return transaction(this.#pool, async (db) => {
      const permission = await readPermission(db, scope, pointer.permissionId);
      const owner = await ticketOwner(db, scope, pointer.ticketId);
      const action = await readAction(db, scope, actionId, true);
      if (!action) throw new Problem(404, "action_missing", "Action not found");
      const existing = await readDispatch(db, scope, actionId);
      if (existing) return existing.generation === generation ? existing.id : undefined;
      if (action.state !== "ready") return;
      if (!permission || Number(permission.active) !== 1 || permission.revision !== action.permissionRevision
          || !owner || owner !== action.actorId || action.expiresAt <= await now(db)) {
        await this.#setState(db, scope, actionId, "blocked", "none");
        return;
      }
      const output = await readOutput(db, scope, action.outputId);
      if (output?.verdict !== "accepted") {
        await this.#setState(db, scope, actionId, "blocked", "none");
        return;
      }
      try {
        await requireCurrentPreferences(db, scope, output.attemptId);
      } catch (error) {
        if (!(error instanceof Problem) || error.code !== "context_invalidated") throw error;
        await this.#setState(db, scope, actionId, "blocked", "none");
        return;
      }
      const id = randomUUID();
      await db.execute(
        `INSERT INTO action_dispatches(tenant_id,workspace_id,action_id,id,recovery_generation,issued_at,valid_until)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,UTC_TIMESTAMP(6),
                LEAST(?,TIMESTAMPADD(SECOND,20,UTC_TIMESTAMP(6))))`,
        [...args(scope), actionId, id, generation, action.expiresAt],
      );
      await this.#setState(db, scope, actionId, "dispatching", "unknown");
      return id;
    });
  }

  async consume(scope: ExecutorIdentity, actionId: string, permitId: string): Promise<Publication | undefined> {
    const generation = await this.#policy.generation(scope);
    const pointer = await this.#requiredAction(scope, actionId);
    return transaction(this.#pool, async (db) => {
      const permission = await readPermission(db, scope, pointer.permissionId);
      if (permission?.connectorId !== scope.connectorId) throw new Problem(404, "action_missing", "Action not found");
      const owner = await ticketOwner(db, scope, pointer.ticketId);
      const action = await readAction(db, scope, actionId, true);
      const original = await readDispatch(db, scope, actionId);
      const retry = original?.id === permitId ? undefined : await readRetry(db, scope, actionId);
      const permit = retry ?? original;
      if (!action?.executionId || permit?.id !== permitId || permit.generation !== generation || permit.consumedAt) return;
      if (action.state !== "dispatching" || permit.validUntil <= await now(db) || Number(permission.active) !== 1
          || permission.revision !== action.permissionRevision || !owner || owner !== action.actorId) {
        if (action.state === "dispatching") await this.#setState(db, scope, actionId, "blocked", "none");
        return;
      }
      const output = await readOutput(db, scope, action.outputId);
      if (output?.verdict !== "accepted") throw problem("output_unverified", "Output has no valid verification");
      await requireCurrentPreferences(db, scope, output.attemptId);
      const [slot] = await db.execute<Array<RowDataPacket & { rule: string; business: Buffer }>>(
        `SELECT BIN_TO_UUID(rule_id) AS rule,business_key AS business FROM tickets
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [...args(scope), action.ticketId],
      );
      if (!slot[0]) throw new Error("Publication ticket slot is unavailable");
      const operationKey = hashJson({ kind: "ticket", rule: slot[0].rule, business: slot[0].business.toString("hex"),
        slot: action.slot.toString("hex") }).toString("hex");
      const table = retry ? "action_retry_permits" : "action_dispatches";
      await db.execute(
        `UPDATE ${table} SET consumed_at=UTC_TIMESTAMP(6)
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [...args(scope), permitId],
      );
      return {
        actionId, executionId: action.executionId, document: output.document, operationKey,
        ...(retry ? { retry: retry.authorization } : {}),
        capability: {
          connectorId: permission.connectorId, capability: permission.capability,
          version: permission.version, target: permission.target.toString("utf8"),
        },
      };
    });
  }

  async commitVerifiedRetry(
    scope: Scope,
    actionId: string,
    verifier: { connectorId: string; key: KeyObject },
    proof: Json,
    signature: Buffer,
  ): Promise<string> {
    const generation = await this.#policy.generation(scope);
    const pointer = await this.#requiredAction(scope, actionId);
    return transaction(this.#pool, async (db) => {
      const permission = await readPermission(db, scope, pointer.permissionId);
      const owner = await ticketOwner(db, scope, pointer.ticketId);
      const action = await readAction(db, scope, actionId, true);
      const original = await readDispatch(db, scope, actionId);
      const clock = await now(db);
      if (!action?.executionId || !original?.consumedAt || original.generation !== generation
        || action.state !== "unknown" || action.effect !== "unknown" || Number(action.conflict) === 1
        || !permission || permission.connectorId !== verifier.connectorId || Number(permission.active) !== 1
        || permission.revision !== action.permissionRevision || owner !== action.actorId || action.expiresAt <= clock) {
        throw problem("retry_state", "The original execution cannot be retried");
      }
      if (await readRetry(db, scope, actionId)) throw problem("retry_reserved", "A protected retry has already been reserved");
      const output = await readOutput(db, scope, action.outputId);
      if (output?.verdict !== "accepted") throw problem("output_unverified", "Output has no valid verification");
      await requireCurrentPreferences(db, scope, output.attemptId);
      const authorization = authorizeProviderRetry({
        tenantId: scope.tenantId, workspaceId: scope.workspaceId, connectorId: permission.connectorId,
        executionId: action.executionId, priorPermitId: original.id, capability: permission.capability,
        version: permission.version, approvalDigest: action.digest.toString("hex"), firstPermitAt: original.issuedAt.replace(" ", "T") + "Z",
      }, verifier.key, proof, signature, clock.replace(" ", "T") + "Z");
      const id = randomUUID();
      await db.execute(
        `INSERT INTO action_retry_permits(tenant_id,workspace_id,id,action_id,prior_permit_id,recovery_generation,
           authorization,proof_digest,valid_until)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,?,
           LEAST(?,?,TIMESTAMPADD(SECOND,20,UTC_TIMESTAMP(6))))`,
        [...args(scope), id, action.id, original.id, generation, canonicalJson(authorization), hashJson(proof), action.expiresAt,
          authorization.providerNotAfter.replace("T", " ").slice(0, -1)],
      );
      await this.#setState(db, scope, actionId, "dispatching", "unknown");
      return id;
    });
  }

  async record(
    scope: ExecutorIdentity, actionId: string, executionId: string, observation: EffectObservation,
  ): Promise<void> {
    if (!observation.evidence || observation.evidence.length > 2000) throw new Problem(422, "evidence_invalid", "Invalid evidence");
    const digest = hashJson({ outcome: observation.outcome, evidence: observation.evidence });
    const pointer = await this.#requiredAction(scope, actionId);
    await transaction(this.#pool, async (db) => {
      const permission = await readPermission(db, scope, pointer.permissionId);
      const action = await readAction(db, scope, actionId, true);
      const dispatch = await readDispatch(db, scope, actionId);
      if (!action || action.executionId !== executionId || permission?.connectorId !== scope.connectorId || !dispatch?.consumedAt) {
        throw new Problem(404, "execution_missing", "No matching dispatched execution");
      }
      const [prior] = await db.execute<Array<RowDataPacket & { digest: Buffer }>>(
        `SELECT digest FROM action_observations WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)
           AND action_id=UUID_TO_BIN(?) AND observation_id=UUID_TO_BIN(?)`,
        [...args(scope), actionId, observation.id],
      );
      if (prior[0]) {
        if (prior[0].digest.equals(digest)) return;
        throw problem("observation_conflict", "Observation identity has conflicting evidence");
      }
      await db.execute(
        `INSERT INTO action_observations(tenant_id,workspace_id,action_id,observation_id,digest,outcome,evidence,observed_at)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,?,UTC_TIMESTAMP(6))`,
        [...args(scope), actionId, observation.id, digest, observation.outcome, observation.evidence],
      );
      if (action.state === "proposed") throw new Error("A proposed action cannot already have a consumed permit");
      const projection = applyObservation({
        state: action.state, effect: action.effect, conflict: Number(action.conflict) === 1,
      }, observation.outcome);
      await this.#setState(db, scope, actionId, projection.state, projection.effect, projection.conflict);
    });
  }

  async #requiredAction(scope: Scope, id: string): Promise<Action> {
    const action = await readAction(this.#pool, scope, id);
    if (!action) throw new Problem(404, "action_missing", "Action not found");
    return action;
  }

  async #setState(
    db: PoolConnection, scope: Scope, id: string, state: Action["state"], effect: Action["effect"], conflict = false,
  ) {
    await db.execute(
      `UPDATE ticket_actions SET state=?,effect=?,evidence_conflict=?
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
      [state, effect, conflict, ...args(scope), id],
    );
  }
}
