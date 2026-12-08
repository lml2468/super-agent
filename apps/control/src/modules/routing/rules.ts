import { randomUUID } from "node:crypto";
import type { Pool, RowDataPacket } from "mysql2/promise";
import { z } from "zod";
import { uuidSchema } from "../../../../../packages/connector-sdk/src/events.ts";
import type { Json } from "../../../../../packages/connector-sdk/src/events.ts";
import type { Scope, WorkClaim } from "../../../../../packages/internal-protocol/src/identity.ts";
import type { IngressStore } from "../ingress/store.ts";
import { planCriticalNotice } from "../attention/notices.ts";
import { note } from "../execution/timeline.ts";
import { enqueueAssessment } from "./assessment.ts";
import { signalEvidence } from "../attention/signals.ts";
import { canonicalJson } from "../../platform/digest.ts";
import { transaction } from "../../platform/mysql.ts";
import { projectFacts, projectionSchema } from "../../../../../packages/internal-protocol/src/assessment.ts";
import { queueNextTurn } from "../execution/turns.ts";

interface RuleEvidence extends RowDataPacket {
  ruleId: string;
  revision: string;
  recipientId: string;
  businessField: string | null;
  payload: Json;
  eventType: string;
  occurrenceField: string | null;
  severityField: string | null;
  deliveryLevels: number[] | null;
  contextFields: string[] | null;
}

interface IdRow extends RowDataPacket {
  id: string;
  state: "open" | "closed";
}

const ruleFields = {
  connectorId: uuidSchema,
  eventType: z.string().min(1).max(127).regex(/^[a-z][a-z0-9._-]*$/),
  recipientId: uuidSchema,
};

export const newRuleSchema = z.discriminatedUnion("target", [
  z.strictObject({ ...ruleFields, target: z.literal("critical_inbox"), signal: z.strictObject({
    occurrenceField: z.string().regex(/^[a-zA-Z][a-zA-Z0-9_]{0,99}$/),
    severityField: z.string().regex(/^[a-zA-Z][a-zA-Z0-9_]{0,99}$/),
    deliveryLevels: z.array(z.number().int().min(1).max(3)).min(1).max(3),
  }).optional() }),
  z.strictObject({ ...ruleFields, target: z.literal("ticket"), businessField: z.string().min(1).max(100),
    contextFields: projectionSchema.shape.fields.optional() }),
]);

export type NewRule = z.infer<typeof newRuleSchema>;

export async function createRule(pool: Pool, scope: Scope, input: NewRule): Promise<string> {
  const rule = newRuleSchema.parse(input);
  const id = randomUUID();
  await transaction(pool, async (db) => {
    await db.execute(
      `INSERT INTO event_rules(tenant_id,workspace_id,id,connector_id,event_type,target,recipient_id,business_field)
       VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,UUID_TO_BIN(?),?)`,
      [scope.tenantId, scope.workspaceId, id, rule.connectorId, rule.eventType, rule.target, rule.recipientId,
        rule.target === "ticket" ? rule.businessField : null],
    );
    if (rule.target === "critical_inbox" && rule.signal) {
      await db.execute(
        `INSERT INTO signal_policies(tenant_id,workspace_id,rule_id,occurrence_field,severity_field,delivery_levels)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,?)`,
        [scope.tenantId, scope.workspaceId, id, rule.signal.occurrenceField, rule.signal.severityField, canonicalJson(rule.signal.deliveryLevels)],
      );
    }
    if (rule.target === "ticket" && rule.contextFields) {
      await db.execute(
        `INSERT INTO ticket_rule_context(tenant_id,workspace_id,rule_id,fields)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?)`,
        [scope.tenantId, scope.workspaceId, id, canonicalJson(rule.contextFields)],
      );
    }
  });
  return id;
}

function businessKey(payload: Json, field: string | null): string | undefined {
  if (!field || !payload || typeof payload !== "object" || Array.isArray(payload) || !Object.hasOwn(payload, field)) return;
  const input = payload[field];
  if (typeof input !== "string" || input.length === 0 || Buffer.byteLength(input) > 255) return;
  return input;
}

export async function runRuleConsumer(
  inbound: IngressStore,
  scope: Scope,
  queue: WorkClaim["queue"],
): Promise<boolean> {
  const claim = await inbound.claim(scope, queue);
  if (!claim) return false;
  const { tenantId, workspaceId } = scope;
  await inbound.process(scope, claim, async (db) => {
    const [scheduled] = await db.execute<Array<RowDataPacket & { eligible: number | string }>>(
      `SELECT (s.revision=o.schedule_revision AND s.state<>'paused' AND s.delegation_revision=d.revision
        AND d.state='active' AND d.expires_at>UTC_TIMESTAMP(6)) AS eligible
       FROM schedule_occurrences o
       JOIN schedules s ON s.tenant_id=o.tenant_id AND s.workspace_id=o.workspace_id AND s.id=o.schedule_id
       JOIN delegations d ON d.tenant_id=s.tenant_id AND d.workspace_id=s.workspace_id AND d.id=s.delegation_id
       WHERE o.tenant_id=UUID_TO_BIN(?) AND o.workspace_id=UUID_TO_BIN(?) AND o.event_id=UUID_TO_BIN(?) FOR SHARE`,
      [tenantId, workspaceId, claim.eventId],
    );
    if (scheduled[0] && Number(scheduled[0].eligible) !== 1) {
      return { disposition: "schedule_stopped", document: {} };
    }
    if (queue === "routing") await enqueueAssessment(db, scope, claim.eventId);
    const target = queue === "attention" ? "critical_inbox" : "ticket";
    const [rules] = await db.execute<RuleEvidence[]>(
      `SELECT BIN_TO_UUID(r.id) AS ruleId,r.revision,
              BIN_TO_UUID(r.recipient_id) AS recipientId,r.business_field AS businessField,e.event_type AS eventType,
              JSON_EXTRACT(e.event_document,'$.payload') AS payload,s.occurrence_field AS occurrenceField,
              s.severity_field AS severityField,s.delivery_levels AS deliveryLevels,p.fields AS contextFields
       FROM ingress_events e
       JOIN connector_instances c ON c.tenant_id=e.tenant_id AND c.workspace_id=e.workspace_id AND c.id=e.connector_id
       JOIN event_rules r ON r.tenant_id=e.tenant_id AND r.workspace_id=e.workspace_id AND r.connector_id=e.connector_id
         AND r.event_type=e.event_type AND r.target=?
       LEFT JOIN signal_policies s ON s.tenant_id=r.tenant_id AND s.workspace_id=r.workspace_id AND s.rule_id=r.id
       LEFT JOIN ticket_rule_context p ON p.tenant_id=r.tenant_id AND p.workspace_id=r.workspace_id AND p.rule_id=r.id
       WHERE e.tenant_id=UUID_TO_BIN(?) AND e.workspace_id=UUID_TO_BIN(?) AND e.id=UUID_TO_BIN(?)
         AND c.state='active' AND r.enabled=TRUE FOR SHARE`,
      [target, tenantId, workspaceId, claim.eventId],
    );
    const rule = rules[0];
    if (!rule) return { disposition: "no_matching_rule", document: {} };
    if (queue === "attention") {
      const signal = rule.occurrenceField && rule.severityField && rule.deliveryLevels
        ? await signalEvidence(db, scope, claim.eventId, rule.ruleId, rule.payload, {
            occurrenceField: rule.occurrenceField, severityField: rule.severityField, deliveryLevels: rule.deliveryLevels,
          })
        : undefined;
      const itemId = randomUUID();
      await db.execute(
        `INSERT INTO attention_inbox(tenant_id,workspace_id,recipient_id,id,event_id,rule_id,rule_revision,published_at)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,UTC_TIMESTAMP(6))`,
        [tenantId, workspaceId, rule.recipientId, itemId, claim.eventId, rule.ruleId, rule.revision],
      );
      if (!signal || signal.allowNotice) {
        await planCriticalNotice(db, scope, {
          ruleId: rule.ruleId, ruleRevision: rule.revision, recipientId: rule.recipientId,
          eventId: claim.eventId, eventType: rule.eventType,
          ...(signal?.occurrenceId && signal.level ? { signal: { occurrenceId: signal.occurrenceId, severity: signal.level } } : {}),
        });
      }
      return { disposition: "critical_inbox", document: { itemId, ruleId: rule.ruleId } };
    }

    const business = businessKey(rule.payload, rule.businessField);
    if (!business) return { disposition: "missing_business_key", document: { ruleId: rule.ruleId } };
    const ticket = randomUUID();
    await db.execute(
      `INSERT INTO tickets(tenant_id,workspace_id,id,rule_id,rule_revision,business_key,owner_id,first_event_id,created_at)
       VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,UUID_TO_BIN(?),UUID_TO_BIN(?),UTC_TIMESTAMP(6))
       ON DUPLICATE KEY UPDATE id=tickets.id`,
      [tenantId, workspaceId, ticket, rule.ruleId, rule.revision, Buffer.from(business), rule.recipientId, claim.eventId],
    );
    const [ids] = await db.execute<IdRow[]>(
      `SELECT BIN_TO_UUID(id) AS id,state FROM tickets
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND rule_id=UUID_TO_BIN(?) AND business_key=?`,
      [tenantId, workspaceId, rule.ruleId, Buffer.from(business)],
    );
    const saved = ids[0];
    if (!saved) throw new Error("Ticket disappeared inside the acceptance transaction");
    const ticketId = saved.id;
    if (saved.state === "closed") return { disposition: "ticket_closed", document: { ticketId } };
    const created = ticketId === ticket;
    if (created) {
      await db.execute(
        `INSERT INTO ticket_mandates(tenant_id,workspace_id,ticket_id,mode,state)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),'prepare','active')`,
        [tenantId, workspaceId, ticketId],
      );
    }
    await db.execute(
      `INSERT INTO ticket_inputs(tenant_id,workspace_id,ticket_id,event_id,facts,attached_at)
       VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,UTC_TIMESTAMP(6))`,
      [tenantId, workspaceId, ticketId, claim.eventId, canonicalJson(projectFacts(rule.payload, rule.contextFields ?? []))],
    );
    await note(db, scope, ticketId, "input.attached", { eventId: claim.eventId });
    const turnId = await queueNextTurn(db, scope, ticketId);
    if (!turnId) return { disposition: "existing_ticket", document: { ticketId, ruleId: rule.ruleId } };
    await note(db, scope, ticketId, created ? "ticket.accepted" : "turn.followup_queued", { turnId, eventId: claim.eventId });
    return { disposition: created ? "ticket_accepted" : "ticket_followup", document: { ticketId, turnId, ruleId: rule.ruleId } };
  });
  return true;
}

export async function readInbox(pool: Pool, actor: Scope & { id: string }) {
  const [rows] = await pool.execute<RowDataPacket[]>(
    `SELECT BIN_TO_UUID(a.id) AS id,BIN_TO_UUID(a.event_id) AS eventId,a.published_at AS publishedAt,e.event_type AS eventType,
            BIN_TO_UUID(o.id) AS occurrenceId,o.highest_level AS severity,o.observations
     FROM attention_inbox a
     JOIN ingress_events e ON e.tenant_id=a.tenant_id AND e.workspace_id=a.workspace_id AND e.id=a.event_id
     JOIN connector_instances c ON c.tenant_id=e.tenant_id AND c.workspace_id=e.workspace_id AND c.id=e.connector_id
     JOIN event_rules r ON r.tenant_id=a.tenant_id AND r.workspace_id=a.workspace_id AND r.id=a.rule_id
       AND r.revision=a.rule_revision AND r.recipient_id=a.recipient_id
     LEFT JOIN signal_evidence se ON se.tenant_id=a.tenant_id AND se.workspace_id=a.workspace_id AND se.event_id=a.event_id
     LEFT JOIN signal_occurrences o ON o.tenant_id=se.tenant_id AND o.workspace_id=se.workspace_id AND o.id=se.occurrence_id
     WHERE a.tenant_id=UUID_TO_BIN(?) AND a.workspace_id=UUID_TO_BIN(?) AND a.recipient_id=UUID_TO_BIN(?)
       AND c.state='active' AND r.enabled=TRUE AND (o.id IS NULL OR o.last_event_id=a.event_id)
     ORDER BY a.published_at DESC,a.id DESC LIMIT 100`,
    [actor.tenantId, actor.workspaceId, actor.id],
  );
  return rows;
}
