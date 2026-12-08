import { randomUUID } from "node:crypto";
import type { Pool, PoolConnection, RowDataPacket } from "mysql2/promise";
import type { z } from "zod";
import type { Json } from "../../../../../packages/connector-sdk/src/events.ts";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";
import { assessmentSchema, projectFacts, projectionSchema } from "../../../../../packages/internal-protocol/src/assessment.ts";
import { canonicalJson } from "../../platform/digest.ts";
import { transaction } from "../../platform/mysql.ts";
import { Problem } from "../../platform/problem.ts";

type Assessment = z.infer<typeof assessmentSchema>;
type Facts = Record<string, string | boolean | number>;
interface Candidate extends RowDataPacket {
  eventId: string;
  eventType: string;
  facts: Facts;
  status: string;
  current: number | string;
  runs: number | string;
  assessment: Assessment | null;
}
const keys = (scope: Scope) => [scope.tenantId, scope.workspaceId];

export async function enqueueAssessment(db: PoolConnection, scope: Scope, eventId: string) {
  const [events] = await db.execute<Array<RowDataPacket & {
    connectorId: string; type: string; revision: string; fields: string[]; payload: Json;
  }>>(
    `SELECT BIN_TO_UUID(e.connector_id) AS connectorId,e.event_type AS type,s.revision,s.fields,
            JSON_EXTRACT(e.event_document,'$.payload') AS payload
     FROM ingress_events e JOIN semantic_sources s ON s.tenant_id=e.tenant_id AND s.workspace_id=e.workspace_id
      AND s.connector_id=e.connector_id AND s.event_type=e.event_type
     JOIN connector_instances c ON c.tenant_id=e.tenant_id AND c.workspace_id=e.workspace_id AND c.id=e.connector_id
     WHERE e.tenant_id=UUID_TO_BIN(?) AND e.workspace_id=UUID_TO_BIN(?) AND e.id=UUID_TO_BIN(?)
       AND s.is_enabled AND c.state='active' FOR SHARE`,
    [...keys(scope), eventId],
  );
  const event = events[0];
  if (!event) return;
  const facts = projectFacts(event.payload, event.fields);
  if (!Object.keys(facts).length) return;
  await db.execute(
    `INSERT INTO semantic_assessments(tenant_id,workspace_id,event_id,connector_id,event_type,source_revision,queued_at,facts)
     VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,?,UTC_TIMESTAMP(6),?)`,
    [...keys(scope), eventId, event.connectorId, event.type, event.revision, canonicalJson(facts)],
  );
}

const eligible = ` AND a.source_revision=s.revision AND s.is_enabled AND c.state='active'`;
const from = `FROM semantic_assessments a JOIN semantic_sources s ON s.tenant_id=a.tenant_id AND s.workspace_id=a.workspace_id
      AND s.connector_id=a.connector_id AND s.event_type=a.event_type
    JOIN connector_instances c ON c.tenant_id=a.tenant_id AND c.workspace_id=a.workspace_id AND c.id=a.connector_id
    WHERE a.tenant_id=UUID_TO_BIN(?) AND a.workspace_id=UUID_TO_BIN(?)`;
const selected = `BIN_TO_UUID(a.event_id) AS eventId,a.event_type AS eventType,a.facts,a.status,a.runs,a.assessment,
  (a.claim_until>UTC_TIMESTAMP(6)) AS current`;

export class AssessmentStore {
  readonly #pool: Pool;

  constructor(pool: Pool) {
    this.#pool = pool;
  }

  async configure(scope: Scope, connectorId: string, type: string, enabled: boolean, projection?: z.infer<typeof projectionSchema>) {
    if (!enabled) {
      await this.#pool.execute(
        `UPDATE semantic_sources SET revision=revision+1,is_enabled=FALSE
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND connector_id=UUID_TO_BIN(?) AND event_type=? AND is_enabled`,
        [...keys(scope), connectorId, type],
      );
      return;
    }
    const { fields } = projectionSchema.parse(projection);
    const normalized = canonicalJson([...new Set(fields)].sort());
    await transaction(this.#pool, async (db) => {
      const [connectors] = await db.execute<RowDataPacket[]>(
        `SELECT id FROM connector_instances WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)
         AND state='active' FOR SHARE`, [...keys(scope), connectorId],
      );
      if (!connectors[0]) throw new Problem(404, "connector_not_found", "Connector not found");
      await db.execute(
        `INSERT INTO semantic_sources(tenant_id,workspace_id,connector_id,event_type,is_enabled,fields)
         VALUES(UUID_TO_BIN(?),UUID_TO_BIN(?),UUID_TO_BIN(?),?,TRUE,CAST(? AS JSON)) AS new_source
         ON DUPLICATE KEY UPDATE revision=semantic_sources.revision
           +IF(semantic_sources.is_enabled AND semantic_sources.fields=new_source.fields,0,1),fields=new_source.fields,is_enabled=TRUE`,
        [...keys(scope), connectorId, type, normalized],
      );
    });
  }

  async claim(actor: Scope & { id: string }) {
    return transaction(this.#pool, async (db) => {
      const [rows] = await db.execute<Candidate[]>(
        `SELECT ${selected} ${from} ${eligible} AND (a.status='pending' OR (a.status='leased' AND a.claim_until<=UTC_TIMESTAMP(6)))
         ORDER BY a.queued_at,a.event_id LIMIT 1 FOR UPDATE OF a SKIP LOCKED FOR SHARE OF s,c`, keys(actor),
      );
      const candidate = rows[0];
      if (!candidate) return null;
      if (Number(candidate.runs) >= 3) {
        await db.execute(
          `UPDATE semantic_assessments SET status='exhausted',facts=JSON_OBJECT()
           WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND event_id=UUID_TO_BIN(?)`,
          [...keys(actor), candidate.eventId],
        );
        return null;
      }
      const claimId = randomUUID();
      await db.execute(
        `UPDATE semantic_assessments SET status='leased',runs=runs+1,claim_id=UUID_TO_BIN(?),router_id=UUID_TO_BIN(?),
           claim_until=TIMESTAMPADD(SECOND,30,UTC_TIMESTAMP(6))
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND event_id=UUID_TO_BIN(?)`,
        [claimId, actor.id, ...keys(actor), candidate.eventId],
      );
      return { eventId: candidate.eventId, eventType: candidate.eventType, claimId, facts: candidate.facts };
    });
  }

  async complete(actor: Scope & { id: string }, eventId: string, claimId: string, input: Assessment) {
    const assessment = assessmentSchema.parse(input);
    return transaction(this.#pool, async (db) => {
      const [rows] = await db.execute<Candidate[]>(
        `SELECT ${selected} ${from} ${eligible} AND a.event_id=UUID_TO_BIN(?) AND a.claim_id=UUID_TO_BIN(?)
         AND a.router_id=UUID_TO_BIN(?) FOR UPDATE`, [...keys(actor), eventId, claimId, actor.id],
      );
      const candidate = rows[0];
      if (candidate?.status === "completed" && canonicalJson(candidate.assessment) === canonicalJson(assessment)) return;
      if (candidate?.status !== "leased" || Number(candidate.current) !== 1) {
        throw new Problem(409, "assessment_stale", "Assessment claim is no longer current");
      }
      if (assessment.evidence.some((key) => !Object.hasOwn(candidate.facts, key))
          || (assessment.evidence.length === 0 && assessment.disposition !== "silent")) {
        throw new Problem(422, "assessment_evidence", "Assessment evidence must reference admitted fields");
      }
      await db.execute(
        `UPDATE semantic_assessments SET status='completed',assessment=?,facts=JSON_OBJECT()
         WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND event_id=UUID_TO_BIN(?)`,
        [canonicalJson(assessment), ...keys(actor), eventId],
      );
    });
  }
}
