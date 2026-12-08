import { randomUUID } from "node:crypto";
import type { Pool, PoolConnection, RowDataPacket } from "mysql2/promise";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";
import type { AttemptLease, ResolvedWait, WaitRequest } from "../../../../../packages/internal-protocol/src/execution.ts";
import type { Json } from "../../../../../packages/connector-sdk/src/events.ts";
import { canonicalJson, hashJson } from "../../platform/digest.ts";
import { transaction } from "../../platform/mysql.ts";
import { Problem } from "../../platform/problem.ts";
import { pinPreferences, requireCurrentPreferences } from "../memory/preferences.ts";
import { recordRestriction } from "../../platform/recovery/restrictions.ts";
import { note } from "./timeline.ts";
import type { ArtifactStore } from "../../platform/artifacts/store.ts";
import { queueNextTurn } from "./turns.ts";

interface Ticket extends RowDataPacket {
  ownerId: string;
  state: "open" | "closed";
  mandateState: "active" | "revoked";
  revision: string;
}

interface Turn extends RowDataPacket {
  turnId: string;
  state: "queued" | "running" | "waiting" | "paused" | "completed" | "canceled" | "failed";
}

interface Candidate extends RowDataPacket {
  ticketId: string;
  turnId: string;
}

interface ContextRow extends RowDataPacket {
  businessKey: Buffer;
}

interface OutputRow extends Candidate {
  attemptId: string;
  digest: Buffer;
}

interface VerdictRow extends RowDataPacket {
  verifierId: string;
  verdict: string;
  evidence: string;
}

interface ResolvedRow extends RowDataPacket, ResolvedWait {
  attemptId: string;
}

interface Lease extends RowDataPacket {
  epoch: string;
  holderId: string | null;
  attemptId: string | null;
  untilAt: string | null;
}

interface Wait extends RowDataPacket {
  turnId: string;
  attemptId: string;
  prompt: string;
  checkpoint: Json;
  state: "open" | "answered" | "timed_out" | "canceled";
  deadlineAt: string;
  revision: string;
  commandId: string | null;
  digest: Buffer | null;
  actionId: string | null;
}

const scopeArgs = (scope: Scope) => [scope.tenantId, scope.workspaceId];

function stale() {
  return new Problem(409, "stale_attempt", "Execution attempt is no longer current");
}

async function clock(db: PoolConnection): Promise<string> {
  const [rows] = await db.query<Array<RowDataPacket & { now: string }>>("SELECT UTC_TIMESTAMP(6) AS now");
  if (!rows[0]) throw new Error("Database time unavailable");
  return rows[0].now;
}

function sqlTime(input: string): string {
  const date = new Date(input);
  if (!Number.isFinite(date.valueOf())) throw new Problem(422, "invalid_deadline", "Invalid deadline");
  return date.toISOString().replace("T", " ").slice(0, -1) + "000";
}

async function lockTicket(db: PoolConnection, scope: Scope, ticketId: string): Promise<Ticket | undefined> {
  const [rows] = await db.execute<Ticket[]>(
    `SELECT BIN_TO_UUID(t.owner_id) AS ownerId,t.state,t.revision,
            IF(c.state='active',m.state,'revoked') AS mandateState FROM tickets t
     JOIN ticket_mandates m ON m.tenant_id=t.tenant_id AND m.workspace_id=t.workspace_id AND m.ticket_id=t.id
     JOIN ingress_events e ON e.tenant_id=t.tenant_id AND e.workspace_id=t.workspace_id AND e.id=t.first_event_id
     JOIN connector_instances c ON c.tenant_id=e.tenant_id AND c.workspace_id=e.workspace_id AND c.id=e.connector_id
     WHERE t.tenant_id=UUID_TO_BIN(?) AND t.workspace_id=UUID_TO_BIN(?) AND t.id=UUID_TO_BIN(?) FOR UPDATE`,
    [...scopeArgs(scope), ticketId],
  );
  return rows[0];
}

async function lockTurn(db: PoolConnection, scope: Scope, ticketId: string, turnId: string): Promise<Turn | undefined> {
  const [rows] = await db.execute<Turn[]>(
    `SELECT BIN_TO_UUID(id) AS turnId,state FROM ticket_turns
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND ticket_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) FOR UPDATE`,
    [...scopeArgs(scope), ticketId, turnId],
  );
  return rows[0];
}

async function lockLease(db: PoolConnection, scope: Scope, ticketId: string): Promise<Lease | undefined> {
  const [rows] = await db.execute<Lease[]>(
    `SELECT epoch,BIN_TO_UUID(holder_id) AS holderId,BIN_TO_UUID(attempt_id) AS attemptId,until_at AS untilAt
     FROM ticket_leases
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND ticket_id=UUID_TO_BIN(?) FOR UPDATE`,
    [...scopeArgs(scope), ticketId],
  );
  return rows[0];
}

async function release(db: PoolConnection, scope: Scope, attempt: AttemptLease, state: "released" | "finished") {
  await db.execute(
    `UPDATE ticket_attempts SET state=?,ended_at=UTC_TIMESTAMP(6)
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
    [state, ...scopeArgs(scope), attempt.attemptId],
  );
  await db.execute(
    `UPDATE ticket_leases SET holder_id=NULL,attempt_id=NULL,until_at=NULL
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND ticket_id=UUID_TO_BIN(?)`,
    [...scopeArgs(scope), attempt.ticketId],
  );
}

export class TicketRuntime {
  readonly #pool: Pool;
  readonly #artifacts: ArtifactStore | undefined;
  readonly #attemptLimit: number;

  constructor(pool: Pool, artifacts?: ArtifactStore, attemptLimit = 8) {
    if (!Number.isSafeInteger(attemptLimit) || attemptLimit < 1 || attemptLimit > 100) throw new RangeError("Invalid turn attempt limit");
    this.#pool = pool;
    this.#artifacts = artifacts;
    this.#attemptLimit = attemptLimit;
  }

  async claim(scope: Scope, workerId: string, leaseMs = 30_000): Promise<AttemptLease | undefined> {
    if (!Number.isInteger(leaseMs) || leaseMs < 1 || leaseMs > 300_000) throw new RangeError("Invalid attempt lease");
    const [candidates] = await this.#pool.execute<Candidate[]>(
      `SELECT BIN_TO_UUID(r.ticket_id) AS ticketId,BIN_TO_UUID(r.id) AS turnId
       FROM ticket_turns r
       JOIN tickets t ON t.tenant_id=r.tenant_id AND t.workspace_id=r.workspace_id AND t.id=r.ticket_id AND t.state='open'
       JOIN ticket_mandates m ON m.tenant_id=t.tenant_id AND m.workspace_id=t.workspace_id AND m.ticket_id=t.id AND m.state='active'
       JOIN ingress_events e ON e.tenant_id=t.tenant_id AND e.workspace_id=t.workspace_id AND e.id=t.first_event_id
       JOIN connector_instances c ON c.tenant_id=e.tenant_id AND c.workspace_id=e.workspace_id AND c.id=e.connector_id AND c.state='active'
       LEFT JOIN ticket_leases l
         ON l.tenant_id=r.tenant_id AND l.workspace_id=r.workspace_id AND l.ticket_id=r.ticket_id
       WHERE r.tenant_id=UUID_TO_BIN(?) AND r.workspace_id=UUID_TO_BIN(?)
         AND r.state IN ('queued','running') AND (l.until_at IS NULL OR l.until_at<=UTC_TIMESTAMP(6))
       ORDER BY r.queued_at,r.id LIMIT 16`,
      scopeArgs(scope),
    );
    for (const { ticketId, turnId } of candidates) {
      const claimed = await transaction(this.#pool, async (db) => {
        const ticket = await lockTicket(db, scope, ticketId);
        if (ticket?.state !== "open" || ticket.mandateState !== "active") return;
        const turn = await lockTurn(db, scope, ticketId, turnId);
        if (turn?.state !== "queued" && turn?.state !== "running") return;
        await db.execute(
          `INSERT INTO ticket_leases(tenant_id,workspace_id,ticket_id)
           VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?)) ON DUPLICATE KEY UPDATE epoch=ticket_leases.epoch`,
          [...scopeArgs(scope), ticketId],
        );
        const lease = await lockLease(db, scope, ticketId);
        if (!lease) throw new Error("Ticket lease was not installed");
        if (lease.untilAt && lease.untilAt > await clock(db)) return;
        if (lease.attemptId) {
          await db.execute(
            `UPDATE ticket_attempts SET state='expired',ended_at=UTC_TIMESTAMP(6)
             WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) AND state='leased'`,
            [...scopeArgs(scope), lease.attemptId],
          );
        }
        const [usage] = await db.execute<Array<RowDataPacket & { spent: string }>>(
          `SELECT COUNT(*) AS spent FROM ticket_attempts WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND turn_id=UUID_TO_BIN(?)`,
          [...scopeArgs(scope), turnId],
        );
        if (Number(usage[0]?.spent) >= this.#attemptLimit) {
          await db.execute(
            `UPDATE ticket_turns SET state='failed' WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
            [...scopeArgs(scope), turnId],
          );
          await note(db, scope, ticketId, "turn.attempt_budget_exhausted", { turnId });
          return;
        }
        const attemptId = randomUUID();
        const epoch = (BigInt(lease.epoch) + 1n).toString();
        await db.execute(
          `UPDATE ticket_leases SET epoch=?,holder_id=UUID_TO_BIN(?),attempt_id=UUID_TO_BIN(?),
             until_at=TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6))
           WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND ticket_id=UUID_TO_BIN(?)`,
          [epoch, workerId, attemptId, leaseMs * 1000, ...scopeArgs(scope), ticketId],
        );
        await db.execute(
          `INSERT INTO ticket_attempts(tenant_id,workspace_id,id,turn_id,worker_id,epoch,state,started_at)
           VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,'leased',UTC_TIMESTAMP(6))`,
          [...scopeArgs(scope), attemptId, turnId, workerId, epoch],
        );
        await db.execute(
          `UPDATE ticket_turns SET state='running'
           WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
          [...scopeArgs(scope), turnId],
        );
        await note(db, scope, ticketId, "turn.claimed", { turnId, attemptId });
        return { ticketId, turnId, attemptId, workerId, epoch };
      });
      if (claimed) return claimed;
    }
  }

  async yieldForReply(scope: Scope, attempt: AttemptLease, request: WaitRequest): Promise<void> {
    const deadline = sqlTime(request.deadlineAt);
    if (!request.prompt.trim() || request.prompt.length > 1000) {
      throw new Problem(422, "invalid_prompt", "Provide a bounded clarification prompt");
    }
    await transaction(this.#pool, async (db) => {
      const ticket = await lockTicket(db, scope, attempt.ticketId);
      const turn = await lockTurn(db, scope, attempt.ticketId, attempt.turnId);
      const lease = await lockLease(db, scope, attempt.ticketId);
      if (ticket?.state !== "open" || ticket.mandateState !== "active") throw stale();
      const existing = await this.#lockWait(db, scope, request.id);
      if (existing) {
        if (existing.attemptId === attempt.attemptId && existing.turnId === attempt.turnId
            && existing.prompt === request.prompt && existing.deadlineAt === deadline
            && existing.actionId === (request.actionId ?? null)
            && canonicalJson(existing.checkpoint) === canonicalJson(request.checkpoint)) return;
        throw new Problem(409, "wait_conflict", "Wait identity was previously used for other input");
      }
      const now = await clock(db);
      if (turn?.state !== "running" || lease?.epoch !== attempt.epoch || lease.attemptId !== attempt.attemptId
          || lease.holderId !== attempt.workerId || !lease.untilAt || lease.untilAt <= now) throw stale();
      await requireCurrentPreferences(db, scope, attempt.attemptId);
      if (deadline <= now) throw new Problem(422, "deadline_elapsed", "Deadline is already elapsed");
      if (request.actionId) {
        const [actions] = await db.execute<RowDataPacket[]>(
          `SELECT id FROM ticket_actions WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)
           AND ticket_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) FOR SHARE`,
          [...scopeArgs(scope), attempt.ticketId, request.actionId],
        );
        if (!actions[0]) throw new Problem(404, "action_missing", "Ticket action not found");
      }
      await db.execute(
        `INSERT INTO turn_waits(tenant_id,workspace_id,id,turn_id,attempt_id,prompt,checkpoint,state,deadline_at)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,'open',?)`,
        [...scopeArgs(scope), request.id, attempt.turnId, attempt.attemptId, request.prompt, canonicalJson(request.checkpoint), deadline],
      );
      if (request.actionId) {
        await db.execute(
          `INSERT INTO turn_effect_waits(tenant_id,workspace_id,wait_id,action_id) VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?))`,
          [...scopeArgs(scope), request.id, request.actionId],
        );
      }
      await db.execute(
        `UPDATE ticket_turns SET state='waiting' WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [...scopeArgs(scope), attempt.turnId],
      );
      await release(db, scope, attempt, "released");
      await note(db, scope, attempt.ticketId, "turn.waiting", { turnId: attempt.turnId, requestId: request.id });
    });
  }

  async stageArtifact(scope: Scope, attempt: AttemptLease, id: string, content: Uint8Array) {
    const store = this.#artifactStore();
    await transaction(this.#pool, async (db) => {
      const ticket = await lockTicket(db, scope, attempt.ticketId);
      const turn = await lockTurn(db, scope, attempt.ticketId, attempt.turnId);
      const lease = await lockLease(db, scope, attempt.ticketId);
      if (ticket?.state !== "open" || ticket.mandateState !== "active" || turn?.state !== "running"
          || lease?.epoch !== attempt.epoch || lease.attemptId !== attempt.attemptId || lease.holderId !== attempt.workerId
          || !lease.untilAt || lease.untilAt <= await clock(db)) throw stale();
      await requireCurrentPreferences(db, scope, attempt.attemptId);
      await store.reserveForAttempt(db, scope, id, attempt.attemptId, content);
    });
    return store.store(scope, id, content);
  }

  async downloadArtifact(actor: Scope & { id: string }, outputId: string, artifactId: string) {
    const store = this.#artifactStore();
    return transaction(this.#pool, async (db) => {
      const [rows] = await db.execute<OutputRow[]>(
        `SELECT BIN_TO_UUID(o.ticket_id) AS ticketId,BIN_TO_UUID(o.attempt_id) AS attemptId
         FROM ticket_outputs o JOIN artifact_references a ON a.tenant_id=o.tenant_id AND a.workspace_id=o.workspace_id
              AND a.reference_id=o.id AND a.artifact_id=UUID_TO_BIN(?)
         WHERE o.tenant_id=UUID_TO_BIN(?) AND o.workspace_id=UUID_TO_BIN(?) AND o.id=UUID_TO_BIN(?)`,
        [artifactId, ...scopeArgs(actor), outputId],
      );
      const output = rows[0];
      if (!output) throw new Problem(404, "artifact_missing", "Artifact not found");
      const ticket = await lockTicket(db, actor, output.ticketId);
      if (ticket?.ownerId !== actor.id || ticket.mandateState !== "active") {
        throw new Problem(404, "artifact_missing", "Artifact not found");
      }
      await requireCurrentPreferences(db, actor, output.attemptId);
      return store.readVerified(actor, artifactId, db);
    });
  }

  async readOutput(actor: Scope & { id: string }, outputId: string) {
    return transaction(this.#pool, async (db) => {
      const [rows] = await db.execute<Array<OutputRow & { document: Json }>>(
        `SELECT BIN_TO_UUID(ticket_id) AS ticketId,BIN_TO_UUID(turn_id) AS turnId,BIN_TO_UUID(attempt_id) AS attemptId,document,digest
         FROM ticket_outputs WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [...scopeArgs(actor), outputId],
      );
      const output = rows[0];
      const ticket = output ? await lockTicket(db, actor, output.ticketId) : undefined;
      if (!output || ticket?.ownerId !== actor.id || ticket.mandateState !== "active") {
        throw new Problem(404, "output_not_found", "Output not found");
      }
      await requireCurrentPreferences(db, actor, output.attemptId);
      return { id: outputId, ticketId: output.ticketId, turnId: output.turnId, digest: output.digest.toString("hex"), document: output.document };
    });
  }

  #artifactStore(): ArtifactStore {
    if (!this.#artifacts) throw new Problem(404, "artifact_unavailable", "Artifact storage is unavailable");
    return this.#artifacts;
  }

  async submitOutput(scope: Scope, attempt: AttemptLease, outputId: string, document: Json, artifactIds: string[] = []): Promise<void> {
    const artifacts = [...new Set(artifactIds)].sort();
    const digest = hashJson(artifacts.length ? { document, artifacts } : document);
    await transaction(this.#pool, async (db) => {
      const ticket = await lockTicket(db, scope, attempt.ticketId);
      const turn = await lockTurn(db, scope, attempt.ticketId, attempt.turnId);
      const lease = await lockLease(db, scope, attempt.ticketId);
      if (ticket?.state !== "open" || ticket.mandateState !== "active") throw stale();
      const [outputs] = await db.execute<OutputRow[]>(
        `SELECT BIN_TO_UUID(ticket_id) AS ticketId,BIN_TO_UUID(turn_id) AS turnId,BIN_TO_UUID(attempt_id) AS attemptId,digest
         FROM ticket_outputs WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) FOR UPDATE`,
        [...scopeArgs(scope), outputId],
      );
      const existing = outputs[0];
      if (existing) {
        if (existing.ticketId === attempt.ticketId && existing.turnId === attempt.turnId
          && existing.attemptId === attempt.attemptId && existing.digest.equals(digest)) return;
        throw new Problem(409, "output_conflict", "Output identity was previously used for another result");
      }
      if (turn?.state !== "running" || lease?.epoch !== attempt.epoch || lease.attemptId !== attempt.attemptId
          || lease.holderId !== attempt.workerId || !lease.untilAt || lease.untilAt <= await clock(db)) throw stale();
      await requireCurrentPreferences(db, scope, attempt.attemptId);
      for (const artifact of artifacts) {
        const store = this.#artifactStore();
        await store.requireAttempt(db, scope, artifact, attempt.attemptId);
        await store.attach(db, scope, artifact, outputId);
      }
      await db.execute(
        `INSERT INTO ticket_outputs(tenant_id,workspace_id,ticket_id,turn_id,attempt_id,id,document,digest,created_at)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,UTC_TIMESTAMP(6))`,
        [...scopeArgs(scope), attempt.ticketId, attempt.turnId, attempt.attemptId, outputId, canonicalJson(document), digest],
      );
      await db.execute(
        `UPDATE ticket_turns SET state='waiting'
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [...scopeArgs(scope), attempt.turnId],
      );
      await release(db, scope, attempt, "finished");
      await note(db, scope, attempt.ticketId, "output.submitted", { turnId: attempt.turnId, outputId });
    });
  }

  async verifyOutput(
    actor: Scope & { id: string }, outputId: string, verificationId: string, expectedDigest: string,
    verdict: "accepted" | "needs_revision", evidence: string,
  ): Promise<void> {
    if (!/^[0-9a-f]{64}$/.test(expectedDigest) || !evidence.trim() || Buffer.byteLength(evidence) > 16_384) {
      throw new Problem(422, "invalid_verification", "Expected an output digest and bounded evidence");
    }
    const [outputs] = await this.#pool.execute<OutputRow[]>(
      `SELECT BIN_TO_UUID(ticket_id) AS ticketId,BIN_TO_UUID(turn_id) AS turnId,BIN_TO_UUID(attempt_id) AS attemptId,digest
       FROM ticket_outputs WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
      [...scopeArgs(actor), outputId],
    );
    const output = outputs[0];
    if (!output) throw new Problem(404, "output_not_found", "Output not found");
    await transaction(this.#pool, async (db) => {
      const ticket = await lockTicket(db, actor, output.ticketId);
      if (!ticket || ticket.ownerId !== actor.id) throw new Problem(404, "output_not_found", "Output not found");
      const turn = await lockTurn(db, actor, output.ticketId, output.turnId);
      if (ticket.state !== "open" || ticket.mandateState !== "active") throw stale();
      if (output.digest.toString("hex") !== expectedDigest) {
        throw new Problem(409, "output_digest", "Output digest changed");
      }
      const [previous] = await db.execute<VerdictRow[]>(
        `SELECT BIN_TO_UUID(verifier_id) AS verifierId,verdict,evidence FROM output_verdicts
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND output_id=UUID_TO_BIN(?) AND verification_id=UUID_TO_BIN(?)`,
        [...scopeArgs(actor), outputId, verificationId],
      );
      if (previous[0]) {
        if (previous[0].verifierId === actor.id && previous[0].verdict === verdict && previous[0].evidence === evidence) return;
        throw new Problem(409, "verification_conflict", "Verification identity was previously used with different input");
      }
      const [current] = await db.execute<Array<RowDataPacket & { attemptId: string }>>(
        `SELECT BIN_TO_UUID(id) AS attemptId FROM ticket_attempts
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND turn_id=UUID_TO_BIN(?)
         ORDER BY epoch DESC LIMIT 1`,
        [...scopeArgs(actor), output.turnId],
      );
      if (turn?.state !== "waiting" || current[0]?.attemptId !== output.attemptId) {
        throw new Problem(409, "obsolete_output", "Output is no longer current for this turn");
      }
      await requireCurrentPreferences(db, actor, output.attemptId);
      await db.execute(
        `INSERT INTO output_verdicts(tenant_id,workspace_id,output_id,verification_id,verifier_id,verdict,evidence,recorded_at)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,UTC_TIMESTAMP(6))`,
        [...scopeArgs(actor), outputId, verificationId, actor.id, verdict, evidence],
      );
      await db.execute(
        `UPDATE ticket_turns SET state=?,queued_at=UTC_TIMESTAMP(6)
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [verdict === "accepted" ? "completed" : "queued", ...scopeArgs(actor), output.turnId],
      );
      await note(db, actor, output.ticketId, "output.verified", { turnId: output.turnId, outputId, verdict });
      if (verdict === "accepted") {
        const [later] = await db.execute<RowDataPacket[]>(
          `SELECT 1 FROM attempt_input_watermarks w JOIN ticket_events e ON e.tenant_id=w.tenant_id AND e.workspace_id=w.workspace_id
           WHERE w.tenant_id=UUID_TO_BIN(?) AND w.workspace_id=UUID_TO_BIN(?) AND w.attempt_id=UUID_TO_BIN(?)
             AND e.ticket_id=UUID_TO_BIN(?) AND e.kind='input.attached' AND e.seq>w.through_seq LIMIT 1`,
          [...scopeArgs(actor), output.attemptId, output.ticketId],
        );
        if (later.length) {
          const turnId = await queueNextTurn(db, actor, output.ticketId);
          if (turnId) await note(db, actor, output.ticketId, "turn.followup_queued", { turnId });
        }
      }
    });
  }

  async answer(
    actor: Scope & { id: string },
    waitId: string,
    commandId: string,
    expectedRevision: string,
    answer: string,
  ): Promise<void> {
    if (!answer.trim() || Buffer.byteLength(answer) > 16_384) throw new Problem(422, "invalid_reply", "Invalid reply");
    await this.#settle(actor, waitId, { actorId: actor.id, commandId, expectedRevision, answer });
  }

  async expireNext(scope: Scope): Promise<boolean> {
    const [rows] = await this.#pool.execute<Array<RowDataPacket & { id: string }>>(
      `SELECT BIN_TO_UUID(id) AS id FROM turn_waits
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND state='open' AND deadline_at<=UTC_TIMESTAMP(6)
       ORDER BY deadline_at,id LIMIT 1`,
      scopeArgs(scope),
    );
    return rows[0] ? this.#settle(scope, rows[0].id) : false;
  }

  async resolveNextEffectWait(scope: Scope): Promise<boolean> {
    const [rows] = await this.#pool.execute<Array<RowDataPacket & { id: string }>>(
      `SELECT BIN_TO_UUID(w.id) AS id FROM turn_effect_waits l
       JOIN turn_waits w ON w.tenant_id=l.tenant_id AND w.workspace_id=l.workspace_id AND w.id=l.wait_id
       JOIN ticket_actions a ON a.tenant_id=l.tenant_id AND a.workspace_id=l.workspace_id AND a.id=l.action_id
       WHERE l.tenant_id=UUID_TO_BIN(?) AND l.workspace_id=UUID_TO_BIN(?) AND w.state='open'
         AND a.state IN ('succeeded','failed') AND a.evidence_conflict=FALSE
       ORDER BY w.deadline_at,w.id LIMIT 1`, scopeArgs(scope),
    );
    return rows[0] ? this.#settle(scope, rows[0].id) : false;
  }

  async control(
    actor: Scope & { id: string },
    command: { ticketId: string; commandId: string; expectedRevision: string } & (
      | { action: "stop_ticket" }
      | { action: "pause" | "resume" | "cancel"; turnId: string }
    ),
  ): Promise<string> {
    const digest = hashJson(command);
    return transaction(this.#pool, async (db) => {
      const ticket = await lockTicket(db, actor, command.ticketId);
      if (!ticket || ticket.ownerId !== actor.id) throw new Problem(404, "ticket_missing", "Ticket not found");
      const [receipts] = await db.execute<Array<RowDataPacket & { digest: Buffer; revision: string }>>(
        `SELECT digest,accepted_revision AS revision FROM ticket_control_receipts
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND ticket_id=UUID_TO_BIN(?) AND command_id=UUID_TO_BIN(?)`,
        [...scopeArgs(actor), command.ticketId, command.commandId],
      );
      if (receipts[0]) {
        if (receipts[0].digest.equals(digest)) return receipts[0].revision;
        throw new Problem(409, "command_conflict", "Command ID already accepted with different input");
      }
      if (ticket.revision !== command.expectedRevision || ticket.state !== "open") {
        throw new Problem(409, "ticket_revision", "Ticket revision or status changed");
      }
      const revision = (BigInt(ticket.revision) + 1n).toString();
      if (command.action === "stop_ticket") {
        const lease = await lockLease(db, actor, command.ticketId);
        if (lease?.attemptId && lease.holderId) {
          await db.execute(
            `UPDATE ticket_attempts SET state='released',ended_at=UTC_TIMESTAMP(6)
             WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) AND state='leased'`,
            [...scopeArgs(actor), lease.attemptId],
          );
        }
        await db.execute(
          `UPDATE ticket_leases SET holder_id=NULL,attempt_id=NULL,until_at=NULL
           WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND ticket_id=UUID_TO_BIN(?)`,
          [...scopeArgs(actor), command.ticketId],
        );
        await db.execute(
          `UPDATE ticket_mandates SET state='revoked',revision=revision+1
           WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND ticket_id=UUID_TO_BIN(?)`,
          [...scopeArgs(actor), command.ticketId],
        );
        await db.execute(
          `UPDATE ticket_turns SET state='canceled' WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)
           AND ticket_id=UUID_TO_BIN(?) AND state IN ('queued','running','waiting','paused')`,
          [...scopeArgs(actor), command.ticketId],
        );
        await db.execute(
          `UPDATE turn_waits w JOIN ticket_turns t ON t.tenant_id=w.tenant_id AND t.workspace_id=w.workspace_id AND t.id=w.turn_id
           SET w.state='canceled',w.revision=w.revision+1,w.settled_at=UTC_TIMESTAMP(6)
           WHERE t.tenant_id=UUID_TO_BIN(?) AND t.workspace_id=UUID_TO_BIN(?) AND t.ticket_id=UUID_TO_BIN(?) AND w.state='open'`,
          [...scopeArgs(actor), command.ticketId],
        );
        await recordRestriction(db, {
          tenantId: actor.tenantId, workspaceId: actor.workspaceId, commandId: command.commandId,
          kind: "ticket_stopped", subjectId: command.ticketId, objectKey: "", revision,
        });
      } else {
        await this.#controlTurn(db, actor, command.ticketId, command.turnId, command.action);
      }
      await db.execute(
        `UPDATE tickets SET revision=?,state=?
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [revision, command.action === "stop_ticket" ? "closed" : "open", ...scopeArgs(actor), command.ticketId],
      );
      await db.execute(
        `INSERT INTO ticket_control_receipts(tenant_id,workspace_id,ticket_id,command_id,digest,accepted_revision)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?)`,
        [...scopeArgs(actor), command.ticketId, command.commandId, digest, revision],
      );
      await note(db, actor, command.ticketId, "ticket.control", {
        action: command.action, revision,
        ...("turnId" in command ? { turnId: command.turnId } : {}),
      });
      return revision;
    });
  }

  async #controlTurn(db: PoolConnection, scope: Scope, ticketId: string, turnId: string, action: "pause" | "resume" | "cancel") {
    const turn = await lockTurn(db, scope, ticketId, turnId);
    if (!turn) throw new Problem(404, "turn_missing", "Turn not found");
    const prior = turn.state;
    if (prior === "completed" || prior === "canceled" || prior === "failed") {
      throw new Problem(409, "turn_terminal", "Turn already ended");
    }
    let next: Turn["state"];
    if (action === "pause") {
      next = "paused";
      if (prior !== "paused") {
        await db.execute(
          `INSERT INTO paused_turns(tenant_id,workspace_id,turn_id,prior_state)
           VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?)`,
          [...scopeArgs(scope), turnId, prior],
        );
      }
    } else if (action === "cancel") {
      next = "canceled";
      await db.execute(
        `UPDATE turn_waits SET state='canceled',revision=revision+1,settled_at=UTC_TIMESTAMP(6)
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND turn_id=UUID_TO_BIN(?) AND state='open'`,
        [...scopeArgs(scope), turnId],
      );
    } else {
      if (prior !== "paused") throw new Problem(409, "turn_not_paused", "Turn is not paused");
      const [paused] = await db.execute<Array<RowDataPacket & { prior: string }>>(
        `SELECT prior_state AS prior FROM paused_turns
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND turn_id=UUID_TO_BIN(?)`,
        [...scopeArgs(scope), turnId],
      );
      if (!paused[0]) throw new Error("Paused turn is missing its durable phase");
      next = "queued";
      if (paused[0].prior === "waiting") {
        const [conditions] = await db.execute<Array<RowDataPacket & { waiting: number | string }>>(
        `SELECT (
          EXISTS(SELECT 1 FROM turn_waits w WHERE w.tenant_id=t.tenant_id AND w.workspace_id=t.workspace_id AND w.turn_id=t.id AND w.state='open')
          OR EXISTS(SELECT 1 FROM ticket_outputs o
              WHERE o.tenant_id=t.tenant_id AND o.workspace_id=t.workspace_id AND o.turn_id=t.id
                AND NOT EXISTS(SELECT 1 FROM output_verdicts v WHERE v.tenant_id=o.tenant_id AND v.workspace_id=o.workspace_id AND v.output_id=o.id))
         ) AS waiting FROM ticket_turns t WHERE t.tenant_id=UUID_TO_BIN(?) AND t.workspace_id=UUID_TO_BIN(?) AND t.id=UUID_TO_BIN(?)`,
        [...scopeArgs(scope), turnId],
        );
        next = Number(conditions[0]?.waiting) === 1 ? "waiting" : "queued";
      }
    }
    if (prior === "running") {
      const lease = await lockLease(db, scope, ticketId);
      if (lease?.attemptId && lease.holderId) {
        await release(db, scope, {
          ticketId, turnId, epoch: lease.epoch, attemptId: lease.attemptId, workerId: lease.holderId,
        }, "released");
      }
    }
    if (next !== "paused") {
      await db.execute(
        "DELETE FROM paused_turns WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND turn_id=UUID_TO_BIN(?)",
        [...scopeArgs(scope), turnId],
      );
    }
    await db.execute(
      `UPDATE ticket_turns SET state=?,queued_at=UTC_TIMESTAMP(6)
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
      [next, ...scopeArgs(scope), turnId],
    );
  }

  async loadResolvedWait(scope: Scope, turnId: string): Promise<ResolvedWait | undefined> {
    const row = await this.#resolvedWait(this.#pool, scope, turnId);
    if (!row) return;
    const { attemptId: _attemptId, ...value } = row;
    return value;
  }

  async readAttemptContext(scope: Scope, attempt: AttemptLease) {
    return transaction(this.#pool, async (db) => {
      const ticket = await lockTicket(db, scope, attempt.ticketId);
      const turn = await lockTurn(db, scope, attempt.ticketId, attempt.turnId);
      const lease = await lockLease(db, scope, attempt.ticketId);
      if (ticket?.state !== "open" || ticket.mandateState !== "active" || turn?.state !== "running"
          || lease?.epoch !== attempt.epoch || lease.attemptId !== attempt.attemptId
          || lease.holderId !== attempt.workerId || !lease.untilAt || lease.untilAt <= await clock(db)) throw stale();
      const [rows] = await db.execute<ContextRow[]>(
        `SELECT business_key AS businessKey FROM tickets
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [...scopeArgs(scope), attempt.ticketId],
      );
      const context = rows[0];
      if (!context) throw stale();
      const preferences = await pinPreferences(db, { ...scope, id: ticket.ownerId }, attempt.attemptId);
      await db.execute(
        `INSERT INTO attempt_input_watermarks(tenant_id,workspace_id,attempt_id,through_seq)
         SELECT UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),COALESCE(MAX(seq),0) FROM ticket_events
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND ticket_id=UUID_TO_BIN(?) AND kind='input.attached'
         ON DUPLICATE KEY UPDATE through_seq=attempt_input_watermarks.through_seq`,
        [...scopeArgs(scope), attempt.attemptId, ...scopeArgs(scope), attempt.ticketId],
      );
      const [inputs] = await db.execute<Array<RowDataPacket & { eventId: string; type: string; facts: Json }>>(
        `SELECT BIN_TO_UUID(e.id) AS eventId,e.event_type AS type,i.facts FROM ticket_inputs i
         JOIN ingress_events e ON e.tenant_id=i.tenant_id AND e.workspace_id=i.workspace_id AND e.id=i.event_id
         JOIN connector_instances c ON c.tenant_id=e.tenant_id AND c.workspace_id=e.workspace_id AND c.id=e.connector_id
         WHERE i.tenant_id=UUID_TO_BIN(?) AND i.workspace_id=UUID_TO_BIN(?) AND i.ticket_id=UUID_TO_BIN(?) AND c.state='active'
         ORDER BY i.attached_at DESC,i.event_id DESC LIMIT 6`,
        [...scopeArgs(scope), attempt.ticketId],
      );
      const [actions] = await db.execute<RowDataPacket[]>(
        `SELECT BIN_TO_UUID(id) AS id,state,effect FROM ticket_actions
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND ticket_id=UUID_TO_BIN(?)
         ORDER BY expires_at DESC,id LIMIT 6`, [...scopeArgs(scope), attempt.ticketId],
      );
      const row = await this.#resolvedWait(db, scope, attempt.turnId);
      let resolved: ResolvedWait | null = null;
      if (row) {
        const { attemptId, ...value } = row;
        try {
          await requireCurrentPreferences(db, scope, attemptId);
          resolved = value;
        } catch (error) {
          if (!(error instanceof Problem) || error.code !== "context_invalidated") throw error;
          resolved = { id: value.id, state: value.state, checkpoint: null, answer: null };
        }
      }
      return { businessKey: context.businessKey.toString("utf8"), resolved, preferences, inputs, actions };
    });
  }

  async #resolvedWait(db: Pool | PoolConnection, scope: Scope, turnId: string): Promise<ResolvedRow | undefined> {
    const [rows] = await db.execute<ResolvedRow[]>(
      `SELECT BIN_TO_UUID(id) AS id,BIN_TO_UUID(attempt_id) AS attemptId,state,checkpoint,answer FROM turn_waits
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND turn_id=UUID_TO_BIN(?)
         AND state IN ('answered','timed_out') ORDER BY settled_at DESC,id DESC LIMIT 1`,
      [...scopeArgs(scope), turnId],
    );
    return rows[0];
  }

  async #lockWait(db: PoolConnection, scope: Scope, waitId: string): Promise<Wait | undefined> {
    // MySQL's binary protocol omits the fractional part for whole-second values.
    const [rows] = await db.execute<Wait[]>(
      `SELECT BIN_TO_UUID(w.turn_id) AS turnId,BIN_TO_UUID(w.attempt_id) AS attemptId,w.prompt,w.checkpoint,w.state,
              DATE_FORMAT(w.deadline_at,'%Y-%m-%d %H:%i:%s.%f') AS deadlineAt,
              w.revision,BIN_TO_UUID(w.command_id) AS commandId,w.answer_digest AS digest,
              BIN_TO_UUID(l.action_id) AS actionId
       FROM turn_waits w LEFT JOIN turn_effect_waits l ON l.tenant_id=w.tenant_id AND l.workspace_id=w.workspace_id AND l.wait_id=w.id
       WHERE w.tenant_id=UUID_TO_BIN(?) AND w.workspace_id=UUID_TO_BIN(?) AND w.id=UUID_TO_BIN(?) FOR UPDATE`,
      [...scopeArgs(scope), waitId],
    );
    return rows[0];
  }

  async #settle(
    scope: Scope,
    waitId: string,
    reply?: { actorId: string; commandId: string; expectedRevision: string; answer: string },
  ): Promise<boolean> {
    const [rows] = await this.#pool.execute<Candidate[]>(
      `SELECT BIN_TO_UUID(t.ticket_id) AS ticketId,BIN_TO_UUID(t.id) AS turnId
       FROM turn_waits w JOIN ticket_turns t ON t.tenant_id=w.tenant_id AND t.workspace_id=w.workspace_id AND t.id=w.turn_id
       WHERE w.tenant_id=UUID_TO_BIN(?) AND w.workspace_id=UUID_TO_BIN(?) AND w.id=UUID_TO_BIN(?)`,
      [...scopeArgs(scope), waitId],
    );
    const pointer = rows[0];
    if (!pointer) throw new Problem(404, "wait_not_found", "Response request not found");
    return transaction(this.#pool, async (db) => {
      const ticket = await lockTicket(db, scope, pointer.ticketId);
      if (!ticket || (reply && ticket.ownerId !== reply.actorId)) {
        throw new Problem(404, "wait_not_found", "Response request not found");
      }
      const turn = await lockTurn(db, scope, pointer.ticketId, pointer.turnId);
      const wait = await this.#lockWait(db, scope, waitId);
      if (!wait) throw new Problem(404, "wait_not_found", "Response request not found");
      if (reply && wait.actionId) throw new Problem(409, "effect_evidence_required", "Only the authoritative action result can settle this wait");
      const digest = reply ? hashJson({ version: reply.expectedRevision, answer: reply.answer }) : null;
      if (reply && wait.state === "answered" && wait.commandId === reply.commandId && digest?.equals(wait.digest ?? Buffer.alloc(0))) return false;
      if (wait.state !== "open") {
        if (!reply) return false;
        throw new Problem(409, "wait_closed", "Response request has already been resolved");
      }
      if (ticket.state !== "open" || ticket.mandateState !== "active" || (turn?.state !== "waiting" && turn?.state !== "paused")) {
        if (reply) throw new Problem(409, "wait_inactive", "The owning work is no longer active");
        await db.execute(
          `UPDATE turn_waits SET state='canceled',revision=revision+1,settled_at=UTC_TIMESTAMP(6)
           WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
          [...scopeArgs(scope), waitId],
        );
        return true;
      }
      const due = wait.deadlineAt <= await clock(db);
      const effect = wait.actionId ? await this.#readEffectEvidence(db, scope, wait.actionId, wait.deadlineAt) : undefined;
      if (reply && (due || wait.revision !== reply.expectedRevision)) {
        throw new Problem(409, "wait_version", "Reply is late or the request revision changed");
      }
      if (!reply && !effect && !due) return false;
      await db.execute(
        `UPDATE turn_waits SET state=?,revision=revision+1,command_id=UUID_TO_BIN(?),answer=?,answer_digest=?,settled_at=UTC_TIMESTAMP(6)
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
        [reply || effect ? "answered" : "timed_out", reply?.commandId ?? null,
          reply?.answer ?? (effect ? canonicalJson(effect) : null), digest, ...scopeArgs(scope), waitId],
      );
      if (turn.state !== "paused") {
        await db.execute(
          `UPDATE ticket_turns SET state='queued',queued_at=UTC_TIMESTAMP(6)
           WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
          [...scopeArgs(scope), pointer.turnId],
        );
      }
      await note(db, scope, pointer.ticketId, effect ? "wait.effect_settled" : reply ? "wait.answered" : "wait.timed_out",
        { turnId: pointer.turnId, requestId: waitId });
      return true;
    });
  }

  async #readEffectEvidence(db: PoolConnection, scope: Scope, actionId: string, deadline: string) {
    const [rows] = await db.execute<Array<RowDataPacket & { executionId: string; effect: "applied" | "none" }>>(
      `SELECT BIN_TO_UUID(a.execution_id) AS executionId,a.effect FROM ticket_actions a
       WHERE a.tenant_id=UUID_TO_BIN(?) AND a.workspace_id=UUID_TO_BIN(?) AND a.id=UUID_TO_BIN(?)
         AND a.state IN ('succeeded','failed') AND a.evidence_conflict=FALSE AND EXISTS(
           SELECT 1 FROM action_observations o WHERE o.tenant_id=a.tenant_id AND o.workspace_id=a.workspace_id AND o.action_id=a.id
             AND o.outcome=IF(a.effect='applied','applied','definite_none') AND o.observed_at<=?) FOR SHARE`,
      [...scopeArgs(scope), actionId, deadline],
    );
    return rows[0] ? { actionId, executionId: rows[0].executionId, effect: rows[0].effect } : undefined;
  }
}
