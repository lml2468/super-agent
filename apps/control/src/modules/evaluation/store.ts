import { randomUUID } from "node:crypto";
import { Temporal } from "@js-temporal/polyfill";
import { z } from "zod";
import type { Pool, RowDataPacket } from "mysql2/promise";
import { uuidSchema } from "../../../../../packages/connector-sdk/src/events.ts";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";
import { canonicalJson, hashJson } from "../../platform/digest.ts";
import { transaction } from "../../platform/mysql.ts";
import { Problem } from "../../platform/problem.ts";
import { toSqlTime } from "../schedules/calendar.ts";

const fields = { eventId: uuidSchema, commandId: uuidSchema };
export const feedbackSchema = z.strictObject({
  ...fields, kind: z.enum(["seen", "skip", "edit", "approve", "missed"]), reason: z.string().trim().min(1).max(1000),
});
const eventType = z.string().regex(/^[a-z][a-z0-9._-]{0,126}$/);
export const replaySchema = z.strictObject({
  cutoffStart: z.iso.datetime({ offset: true }),
  cutoffEnd: z.iso.datetime({ offset: true }),
  criticalTypes: z.array(eventType).max(100),
});
type Actor = Scope & { id: string };
const args = (scope: Scope) => [scope.tenantId, scope.workspaceId];

export class EvaluationStore {
  readonly #pool: Pool;

  constructor(pool: Pool) {
    this.#pool = pool;
  }

  async feedback(actor: Actor, input: z.infer<typeof feedbackSchema>) {
    const data = feedbackSchema.parse(input);
    const digest = hashJson(data);
    await transaction(this.#pool, async (db) => {
      const [visible] = await db.execute<RowDataPacket[]>(
        `SELECT e.id FROM ingress_events e
         JOIN event_rules r ON r.tenant_id=e.tenant_id AND r.workspace_id=e.workspace_id
            AND r.connector_id=e.connector_id AND r.event_type=e.event_type
         JOIN connector_instances c ON c.tenant_id=e.tenant_id AND c.workspace_id=e.workspace_id AND c.id=e.connector_id
         WHERE e.tenant_id=UUID_TO_BIN(?) AND e.workspace_id=UUID_TO_BIN(?) AND e.id=UUID_TO_BIN(?)
           AND r.recipient_id=UUID_TO_BIN(?) AND r.enabled=TRUE AND c.state='active' FOR SHARE`,
        [...args(actor), data.eventId, actor.id],
      );
      if (visible.length === 0) throw new Problem(404, "event_missing", "Event not found");
      await db.execute(
        `INSERT INTO attention_feedback(tenant_id,workspace_id,author_id,command_id,event_id,kind,rationale,digest,recorded_at)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,?,UTC_TIMESTAMP(6))
         ON DUPLICATE KEY UPDATE digest=attention_feedback.digest`,
        [...args(actor), actor.id, data.commandId, data.eventId, data.kind, data.reason, digest],
      );
      const [rows] = await db.execute<Array<RowDataPacket & { digest: Buffer }>>(
        `SELECT digest FROM attention_feedback WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)
         AND author_id=UUID_TO_BIN(?) AND command_id=UUID_TO_BIN(?)`,
        [...args(actor), actor.id, data.commandId],
      );
      if (!rows[0]?.digest.equals(digest)) throw new Problem(409, "feedback_conflict", "Feedback key was previously accepted");
    });
  }

  async replay(actor: Actor, input: z.infer<typeof replaySchema>) {
    const config = replaySchema.parse(input);
    const from = toSqlTime(Temporal.Instant.from(config.cutoffStart));
    const to = toSqlTime(Temporal.Instant.from(config.cutoffEnd));
    if (from >= to) throw new Problem(422, "replay_period", "Replay start must precede the cutoff");
    const types = new Set(config.criticalTypes);
    const cap = 1500;
    return transaction(this.#pool, async (db) => {
      const [rows] = await db.execute<Array<RowDataPacket & { eventType: string; previous: string | null }>>(
        `SELECT e.event_type AS eventType,d.disposition AS previous
         FROM ingress_events e
         JOIN connector_instances c ON c.tenant_id=e.tenant_id AND c.workspace_id=e.workspace_id AND c.id=e.connector_id
         LEFT JOIN event_decisions d ON d.tenant_id=e.tenant_id AND d.workspace_id=e.workspace_id AND d.event_id=e.id
           AND d.queue_name='attention' AND d.decided_at<=?
         WHERE e.tenant_id=UUID_TO_BIN(?) AND e.workspace_id=UUID_TO_BIN(?) AND c.state='active'
           AND e.accepted_at>=? AND e.accepted_at<=?
         ORDER BY e.accepted_at,e.id LIMIT ${cap + 1}`,
        [to, ...args(actor), from, to],
      );
      const summary = {
        evaluated: Math.min(rows.length, cap),
        truncated: rows.length > cap,
        unchanged: 0,
        wouldAdd: 0,
        wouldSuppress: 0,
        previousUnsettled: 0,
      };
      for (const row of rows.slice(0, cap)) {
        if (row.previous === null) {
          summary.previousUnsettled++;
          continue;
        }
        const old = row.previous === "critical_inbox";
        const proposed = types.has(row.eventType);
        if (old === proposed) summary.unchanged++;
        else if (proposed) summary.wouldAdd++;
        else summary.wouldSuppress++;
      }
      const id = randomUUID();
      await db.execute(
        `INSERT INTO replay_reports(tenant_id,workspace_id,id,author_id,definition,summary,generated_at)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,UTC_TIMESTAMP(6))`,
        [...args(actor), id, actor.id, canonicalJson(config), canonicalJson(summary)],
      );
      return { id, ...summary };
    });
  }
}
