import { randomUUID } from "node:crypto";
import type { Pool, RowDataPacket } from "mysql2/promise";
import { Temporal } from "@js-temporal/polyfill";
import { z } from "zod";
import { uuidSchema } from "../../../../../packages/connector-sdk/src/events.ts";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";
import { hashJson } from "../../platform/digest.ts";
import { Problem } from "../../platform/problem.ts";
import { transaction } from "../../platform/mysql.ts";
import { toSqlTime } from "../schedules/calendar.ts";

const keys = (scope: Scope) => [scope.tenantId, scope.workspaceId];
const e = z.iso.datetime({ offset: true });
export const checkSchema = z.strictObject({
  checkId: uuidSchema, start: e, end: e,
  status: z.enum(["complete", "partial", "unavailable"]),
});
export const briefSchema = z.strictObject({
  policy: z.string().min(1).refine((key) => Buffer.byteLength(key) <= 160),
  windowNo: z.string().regex(/^[1-9][0-9]{0,19}$/),
  start: e, end: e, zone: z.string().min(1).max(100),
});
type Viewer = Scope & { id: string };

function range(start: string, end: string) {
  const from = toSqlTime(Temporal.Instant.from(start));
  const to = toSqlTime(Temporal.Instant.from(end));
  if (from >= to) throw new Problem(422, "invalid_window", "Start must precede end");
  return [from, to] as const;
}

export class Briefs {
  readonly #pool: Pool;

  constructor(pool: Pool) {
    this.#pool = pool;
  }

  async recordCoverage(scope: Scope & { connectorId: string }, input: z.infer<typeof checkSchema>) {
    const parsed = checkSchema.parse(input);
    const [from, to] = range(parsed.start, parsed.end);
    const digest = hashJson({ ...parsed, start: from, end: to });
    await transaction(this.#pool, async (db) => {
      const [sources] = await db.execute<Array<RowDataPacket & { state: string }>>(
        `SELECT state FROM connector_instances
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?) FOR SHARE`,
        [...keys(scope), scope.connectorId],
      );
      if (sources[0]?.state !== "active") throw new Problem(404, "source_unavailable", "Active source not found");
      const [clock] = await db.query<Array<RowDataPacket & { dbNow: string }>>("SELECT UTC_TIMESTAMP(6) AS dbNow");
      if (!clock[0] || to > clock[0].dbNow) {
        throw new Problem(422, "future_coverage", "Coverage cannot extend into the future");
      }
      await db.execute(
        `INSERT INTO source_coverage(tenant_id,workspace_id,connector_id,check_id,covered_from,covered_to,status,digest,reported_at)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,?,?,UTC_TIMESTAMP(6))
         ON DUPLICATE KEY UPDATE digest=source_coverage.digest`,
        [...keys(scope), scope.connectorId, parsed.checkId, from, to, parsed.status, digest],
      );
      const [receipts] = await db.execute<Array<RowDataPacket & { digest: Buffer }>>(
        `SELECT digest FROM source_coverage
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND connector_id=UUID_TO_BIN(?) AND check_id=UUID_TO_BIN(?)`,
        [...keys(scope), scope.connectorId, parsed.checkId],
      );
      if (!receipts[0]?.digest.equals(digest)) throw new Problem(409, "coverage_conflict", "Coverage ID already used");
    });
  }

  async freeze(user: Viewer, input: z.infer<typeof briefSchema>): Promise<string> {
    const parsed = briefSchema.parse(input);
    const [from, to] = range(parsed.start, parsed.end);
    try {
      Temporal.Instant.from(parsed.start).toZonedDateTimeISO(parsed.zone);
    } catch {
      throw new Problem(422, "invalid_zone", "Invalid brief time zone");
    }
    const digest = hashJson({ ...parsed, start: from, end: to });
    const id = randomUUID();
    return transaction(this.#pool, async (db) => {
      await db.execute(
        `INSERT INTO brief_windows(tenant_id,workspace_id,recipient_id,id,policy_key,window_no,starts_at,ends_at,zone_name,digest,frozen_at)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,?,?,?,?,UTC_TIMESTAMP(6))
         ON DUPLICATE KEY UPDATE id=brief_windows.id`,
        [...keys(user), user.id, id, Buffer.from(parsed.policy), parsed.windowNo, from, to, parsed.zone, digest],
      );
      const [requests] = await db.execute<Array<RowDataPacket & { id: string; digest: Buffer; active: number | string }>>(
        `SELECT BIN_TO_UUID(id) AS id,digest,(ends_at<=UTC_TIMESTAMP(6)) AS active FROM brief_windows
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND recipient_id=UUID_TO_BIN(?) AND policy_key=? AND window_no=? FOR UPDATE`,
        [...keys(user), user.id, Buffer.from(parsed.policy), parsed.windowNo],
      );
      const request = requests[0];
      if (!request?.digest.equals(digest)) throw new Problem(409, "brief_conflict", "Brief window already has a different definition");
      if (Number(request.active) !== 1) throw new Problem(409, "brief_still_open", "The brief cutoff has not passed");
      if (request.id !== id) return request.id;
      const matchingNotices = `FROM notice_deliveries n
        JOIN notice_grants g ON g.tenant_id=n.tenant_id AND g.workspace_id=n.workspace_id AND g.id=n.grant_id
        LEFT JOIN signal_evidence se ON se.tenant_id=n.tenant_id AND se.workspace_id=n.workspace_id AND se.event_id=n.event_id
        WHERE n.tenant_id=a.tenant_id AND n.workspace_id=a.workspace_id AND g.recipient_id=a.recipient_id
          AND (n.event_id=a.event_id OR (a.occurrence_id=se.occurrence_id AND CAST(n.body->>'$.signal.severity' AS UNSIGNED)>=a.severity_rank))`;
      await db.execute(
        `INSERT INTO brief_items(tenant_id,workspace_id,brief_id,item_id,disposition)
         WITH candidates AS (
           SELECT i.*,ev.occurrence_id,IF(ev.occurrence_id IS NULL,0,
             CAST(JSON_UNQUOTE(JSON_EXTRACT(e.event_document,CONCAT('$.payload.',p.severity_field))) AS UNSIGNED)) AS severity_rank
           FROM attention_inbox i JOIN event_rules r ON r.tenant_id=i.tenant_id AND r.workspace_id=i.workspace_id AND r.id=i.rule_id
           JOIN ingress_events e ON e.tenant_id=i.tenant_id AND e.workspace_id=i.workspace_id AND e.id=i.event_id
           JOIN connector_instances c ON c.tenant_id=r.tenant_id AND c.workspace_id=r.workspace_id AND c.id=r.connector_id
           LEFT JOIN signal_policies p ON p.tenant_id=r.tenant_id AND p.workspace_id=r.workspace_id AND p.rule_id=r.id
           LEFT JOIN signal_evidence ev ON ev.tenant_id=i.tenant_id AND ev.workspace_id=i.workspace_id AND ev.event_id=i.event_id
           WHERE i.tenant_id=UUID_TO_BIN(?) AND i.workspace_id=UUID_TO_BIN(?) AND i.recipient_id=UUID_TO_BIN(?)
             AND i.published_at>=? AND i.published_at<? AND r.enabled=TRUE AND r.revision=i.rule_revision
             AND r.recipient_id=i.recipient_id AND c.state='active'
         ), ranked AS (
           SELECT candidates.*,ROW_NUMBER() OVER(PARTITION BY COALESCE(occurrence_id,event_id)
             ORDER BY severity_rank DESC,published_at DESC,id DESC) AS preference
           FROM candidates
         )
         SELECT a.tenant_id,a.workspace_id,UUID_TO_BIN(?),a.id,
           IF(EXISTS(SELECT 1 ${matchingNotices} AND n.state IN ('dispatching','unknown')), 'delivery_unconfirmed', 'new_attention')
         FROM ranked a WHERE a.preference=1
           AND NOT EXISTS(SELECT 1 ${matchingNotices} AND n.evidence_conflict=FALSE AND EXISTS(
             SELECT 1 FROM notice_observations o WHERE o.tenant_id=n.tenant_id AND o.workspace_id=n.workspace_id
               AND o.action_id=n.id AND o.outcome='applied' AND o.observed_at<?))`,
        [...keys(user), user.id, from, to, id, to],
      );
      await db.execute(
        `INSERT INTO brief_source_coverage(tenant_id,workspace_id,brief_id,connector_id,disposition)
         SELECT DISTINCT r.tenant_id,r.workspace_id,UUID_TO_BIN(?),r.connector_id,
           IF(EXISTS(SELECT 1 FROM source_coverage x
               WHERE x.tenant_id=r.tenant_id AND x.workspace_id=r.workspace_id AND x.connector_id=r.connector_id
                 AND x.status='complete' AND x.covered_from<=? AND x.covered_to>=?), 'covered', 'coverage_unproven')
         FROM event_rules r JOIN connector_instances c
           ON c.tenant_id=r.tenant_id AND c.workspace_id=r.workspace_id AND c.id=r.connector_id
         WHERE r.tenant_id=UUID_TO_BIN(?) AND r.workspace_id=UUID_TO_BIN(?) AND r.recipient_id=UUID_TO_BIN(?)
           AND r.enabled=TRUE AND c.state='active'`,
        [id, from, to, ...keys(user), user.id],
      );
      return id;
    });
  }

  async read(user: Viewer, id: string) {
    return transaction(this.#pool, async (db) => {
      const [rows] = await db.execute<RowDataPacket[]>(
        `SELECT BIN_TO_UUID(id) AS id,starts_at AS startsAt,ends_at AS endsAt,zone_name AS zone,frozen_at AS frozenAt
         FROM brief_windows WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND recipient_id=UUID_TO_BIN(?)
              AND id=UUID_TO_BIN(?) FOR SHARE`,
        [...keys(user), user.id, id],
      );
      if (!rows[0]) throw new Problem(404, "brief_missing", "Brief not found");
      const [items] = await db.execute<RowDataPacket[]>(
        `SELECT BIN_TO_UUID(i.item_id) AS itemId,i.disposition,e.event_type AS eventType
         FROM brief_items i JOIN attention_inbox a ON a.tenant_id=i.tenant_id AND a.workspace_id=i.workspace_id AND a.id=i.item_id
         JOIN ingress_events e ON e.tenant_id=a.tenant_id AND e.workspace_id=a.workspace_id AND e.id=a.event_id
         JOIN event_rules r ON r.tenant_id=a.tenant_id AND r.workspace_id=a.workspace_id AND r.id=a.rule_id
         JOIN connector_instances c ON c.tenant_id=e.tenant_id AND c.workspace_id=e.workspace_id AND c.id=e.connector_id
         WHERE i.tenant_id=UUID_TO_BIN(?) AND i.workspace_id=UUID_TO_BIN(?) AND i.brief_id=UUID_TO_BIN(?)
           AND r.enabled=TRUE AND r.revision=a.rule_revision AND r.recipient_id=UUID_TO_BIN(?) AND c.state='active'
         ORDER BY a.published_at DESC,a.id LIMIT 100`,
        [...keys(user), id, user.id],
      );
      const [coverage] = await db.execute<RowDataPacket[]>(
        `SELECT BIN_TO_UUID(b.connector_id) AS connectorId,b.disposition FROM brief_source_coverage b
         JOIN connector_instances c ON c.tenant_id=b.tenant_id AND c.workspace_id=b.workspace_id AND c.id=b.connector_id
         WHERE b.tenant_id=UUID_TO_BIN(?) AND b.workspace_id=UUID_TO_BIN(?) AND b.brief_id=UUID_TO_BIN(?)
           AND c.state='active' AND EXISTS(SELECT 1 FROM event_rules r
             WHERE r.tenant_id=b.tenant_id AND r.workspace_id=b.workspace_id AND r.connector_id=b.connector_id
               AND r.recipient_id=UUID_TO_BIN(?) AND r.enabled=TRUE)`,
        [...keys(user), id, user.id],
      );
      return { ...rows[0], items, coverage };
    });
  }
}
