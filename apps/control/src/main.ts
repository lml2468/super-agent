import { localIdentity } from "./http/local-identity.ts";
import { controlServer } from "./http/server.ts";
import { initMigration } from "./migrate.ts";
import { IngressStore } from "./modules/ingress/store.ts";
import { PollStore } from "./modules/ingress/poll-store.ts";
import { TicketRuntime } from "./modules/execution/runtime.ts";
import { Schedules } from "./modules/schedules/store.ts";
import { forgetPreference, setPreference } from "./modules/memory/preferences.ts";
import { mysqlPool } from "./platform/mysql.ts";
import { createRule, readInbox, runRuleConsumer } from "./modules/routing/rules.ts";
import { uuidSchema } from "../../../packages/connector-sdk/src/events.ts";
import { z } from "zod";
import { setTimeout as sleep } from "node:timers/promises";
import type { Scope } from "../../../packages/internal-protocol/src/identity.ts";
import { FileRestrictionJournal } from "./platform/recovery/journal.ts";
import { archiveOne } from "./platform/recovery/restrictions.ts";
import { EffectStore } from "./modules/effects/store.ts";
import { createNoticeGrant, NoticeStore } from "./modules/attention/notices.ts";
import { ticketEvents, ticketView } from "./modules/execution/timeline.ts";
import { Briefs } from "./modules/attention/briefs.ts";
import { fileOutboundPolicy } from "./modules/effects/policy.ts";
import { EvaluationStore } from "./modules/evaluation/store.ts";
import { LocalArtifacts } from "./platform/artifacts/objects.ts";
import { ArtifactStore } from "./platform/artifacts/store.ts";
import { AssessmentStore } from "./modules/routing/assessment.ts";
import { readFile } from "node:fs/promises";
import { oidcIdentity } from "./http/oidc-identity.ts";
import { EffectWork } from "./modules/effects/work.ts";
import { Problem } from "./platform/problem.ts";
import { fairPass } from "./platform/fair-pass.ts";
import { fileRecoveryAccess, recoveryConfigSchema } from "./platform/recovery/access.ts";
import type { RecoveryDirection } from "./platform/recovery/access.ts";
import { workspaceStatus } from "./platform/workspace-status.ts";
import type { RowDataPacket } from "mysql2/promise";

const database = process.env.SUPER_AGENT_DATABASE_URL;
const principals = process.env.SUPER_AGENT_LOCAL_PRINCIPALS;
const oidcConfig = process.env.SUPER_AGENT_OIDC_CONFIG;
const local = process.env.SUPER_AGENT_ENABLE_LOCAL_AUTH === "1";
if (!database) throw new Error("Configure SUPER_AGENT_DATABASE_URL");
if ((local && (oidcConfig || !principals)) || (!local && (!oidcConfig || principals))) throw new Error("Configure exactly one authentication mode");
const identify = oidcConfig
  ? oidcIdentity(JSON.parse(await readFile(oidcConfig, "utf8")))
  : localIdentity(JSON.parse(principals!));

const pool = mysqlPool(database);
const ingress = new IngressStore(pool);
const poll = new PollStore(pool, ingress);
const artifactPath = process.env.SUPER_AGENT_ARTIFACT_DIR;
const artifacts = artifactPath ? new ArtifactStore(pool, new LocalArtifacts(artifactPath)) : undefined;
const attemptLimit = z.coerce.number().int().min(1).max(100).parse(process.env.SUPER_AGENT_TURN_ATTEMPT_LIMIT ?? "8");
const runtime = new TicketRuntime(pool, artifacts, attemptLimit);
const schedules = new Schedules(pool, ingress);
const journalPath = process.env.SUPER_AGENT_RECOVERY_JOURNAL_DIR;
const journal = journalPath ? new FileRestrictionJournal(journalPath) : undefined;
const recoveryPath = process.env.SUPER_AGENT_RECOVERY_CONTROL_PATH;
const gatePath = process.env.SUPER_AGENT_OUTBOUND_POLICY_PATH ?? recoveryPath;
const controlPath = recoveryPath ?? (!local ? gatePath : undefined);
let processGeneration = process.env.SUPER_AGENT_PROCESS_GENERATION;
if (!processGeneration && controlPath) {
  const snapshot = await readFile(controlPath, "utf8").then((value) => recoveryConfigSchema.parse(JSON.parse(value))).catch(() => undefined);
  processGeneration = snapshot?.generation ?? "unconfigured";
}
const recovery = controlPath || !local ? fileRecoveryAccess(controlPath, processGeneration) : undefined;
const outboundPolicy = gatePath ? fileOutboundPolicy(gatePath, processGeneration) : undefined;
const effects = outboundPolicy ? { ticket: new EffectStore(pool, outboundPolicy), notice: new NoticeStore(pool, outboundPolicy), work: new EffectWork(pool) } : undefined;
const scopes = z.array(z.strictObject({ tenantId: uuidSchema, workspaceId: uuidSchema })).parse(
  JSON.parse(process.env.SUPER_AGENT_CONSUMER_SCOPES ?? "[]"),
);
const stopping = new AbortController();
const server = controlServer({
  ingress,
  poll,
  briefs: new Briefs(pool),
  evaluation: new EvaluationStore(pool),
  assessments: new AssessmentStore(pool),
  admin: {
    ingress, poll, schedules,
    createRule: (scope, input) => createRule(pool, scope, input),
    status: (scope) => workspaceStatus(pool, scope),
    ...(effects ? { effects: effects.ticket, noticeGrant: (scope, input) => createNoticeGrant(pool, scope, input) } : {}),
  },
  ...(recovery ? { recovery } : {}),
  ...(effects ? { effects } : {}),
  identify,
  inbox: (user) => readInbox(pool, user),
  runtime,
  tickets: {
    control: (actor, command) => runtime.control(actor, command),
    read: (actor, ticketId) => ticketView(pool, actor, ticketId),
    timeline: (actor, ticketId, after) => ticketEvents(pool, actor, ticketId, after),
  },
  schedules,
  memory: {
    set: (actor, key, input) => setPreference(pool, actor, key, input),
    forget: (actor, key, expectedRevision) => forgetPreference(pool, actor, key, expectedRevision),
  },
  async ready() {
    try {
      const [rows] = await pool.execute<RowDataPacket[]>(
        "SELECT 1 FROM schema_migrations WHERE name = ?",
        [initMigration],
      );
      if (rows.length > 0) return;
    } catch (error) {
      if (!(error instanceof Error && "code" in error && error.code === "ER_NO_SUCH_TABLE")) throw error;
    }
    throw new Problem(503, "schema_not_initialized", "Run the database migrations first");
  },
});
const port = z.coerce.number().int().min(0).max(65535).parse(process.env.PORT ?? "3000");
const host = process.env.SUPER_AGENT_BIND_HOST?.trim() || (local ? "127.0.0.1" : "0.0.0.0");
server.listen(port, host, () => {
  const address = server.address();
  if (address && typeof address === "object") console.log(`Super Agent control is listening on ${address.port}`);
});

async function consume(task: (scope: Scope) => Promise<boolean>, label: string, assigned: Scope[] = scopes, direction?: RecoveryDirection) {
  while (!stopping.signal.aborted) {
    try {
      if (await fairPass(assigned, async (scope) => {
        if (direction && recovery) {
          try {
            await recovery(scope, direction);
          } catch (error) {
            if (error instanceof Problem && (error.code === "recovery_frozen" || error.code === "outbound_frozen")) return false;
            throw error;
          }
        }
        return task(scope);
      }, stopping.signal)) continue;
    } catch (error) {
      if (!(error instanceof Problem && error.code === "outbound_frozen")) {
        console.error(`Background consumer ${label} failed`, error instanceof Error ? error.name : "unknown");
      }
    }
    await sleep(250);
  }
}
const laneCount = z.coerce.number().int().min(1).max(8).parse(process.env.SUPER_AGENT_CONSUMER_LANES ?? "4");
const lanes = Array.from({ length: laneCount }, (_, lane) => scopes.filter((_, index) => index % laneCount === lane))
  .filter((lane) => lane.length > 0);
const consumers = scopes.length === 0 ? [] : [
  ...lanes.flatMap((lane) => (["attention", "routing"] as const)
    .map((queue) => consume((scope) => runRuleConsumer(ingress, scope, queue), queue, lane, "prepare"))),
  consume((scope) => runtime.expireNext(scope), "timeouts", scopes, "prepare"),
  consume((scope) => runtime.resolveNextEffectWait(scope), "effect waits", scopes, "prepare"),
  consume((scope) => schedules.triggerOne(scope), "schedules", scopes, "schedule"),
  ...(effects ? (["ticket", "notice"] as const).map((kind) => consume(async (scope) => {
    const expired = await effects.work.expire(scope, kind);
    const prepared = await effects.work.prepare(scope, kind, (owner, id) => effects[kind].commitDispatch(owner, id));
    return expired || prepared;
  }, `${kind} dispatch`)) : []),
  ...(artifacts ? [consume((scope) => artifacts.collectOne(scope), "artifact cleanup")] : []),
  ...(journal ? [consume((scope) => archiveOne(pool, journal, scope), "recovery evidence")] : []),
];
for (const signal of ["SIGTERM", "SIGINT"] as const) {
  process.once(signal, () => {
    stopping.abort();
    server.close(() => { void Promise.all(consumers).finally(() => pool.end()); });
  });
}
