import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { setTimeout as sleep } from "node:timers/promises";
import type { RowDataPacket } from "mysql2/promise";
import { controlServer } from "../../apps/control/src/http/server.ts";
import { localIdentity } from "../../apps/control/src/http/local-identity.ts";
import { migrate } from "../../apps/control/src/migrate.ts";
import { mysqlPool } from "../../apps/control/src/platform/mysql.ts";
import { IngressStore } from "../../apps/control/src/modules/ingress/store.ts";
import { AssessmentStore } from "../../apps/control/src/modules/routing/assessment.ts";
import { createRule, runRuleConsumer } from "../../apps/control/src/modules/routing/rules.ts";
import { createHarness } from "../../apps/dsh-host/src/run.ts";
import { runRouterOnce } from "../../apps/dsh-host/src/router.ts";
import { ScriptedModel } from "../../apps/dsh-host/test/scripted-model.ts";
import { fairPass } from "../../apps/control/src/platform/fair-pass.ts";
import { PollStore } from "../../apps/control/src/modules/ingress/poll-store.ts";
import type { SourceEvent } from "../../packages/connector-sdk/src/events.ts";
import type { PollGrant, PollReceipt } from "../../packages/connector-sdk/src/polling.ts";

const url = process.env.SUPER_AGENT_TEST_DATABASE_URL;
assert(url, "Use an isolated MySQL database with SUPER_AGENT_TEST_DATABASE_URL");
const duration = Number(process.env.SUPER_AGENT_LOAD_SECONDS ?? 300);
assert(Number.isInteger(duration) && duration >= 1 && duration <= 600);
const rate = 50;
const total = duration * rate;
const tenantId = randomUUID();
await migrate(url);
const pool = mysqlPool(url);
const inbound = new IngressStore(pool);
const pollStore = new PollStore(pool, inbound);
const assessment = new AssessmentStore(pool);
const cohort = Array.from({ length: 100 }, () => ({
  scope: { tenantId, workspaceId: randomUUID() }, connectorId: randomUUID(),
  recipientId: randomUUID(), routerId: randomUUID(), ingressToken: randomUUID(), routerToken: randomUUID(),
}));
const digest = (value: string) => createHash("sha256").update(value).digest("hex");
for (const target of cohort) {
  const { scope, connectorId, recipientId } = target;
  await inbound.register(scope, connectorId, "Load fixture", {
    version: 1, modes: ["push", "poll"], effects: [],
    inputs: ["load.critical", "load.ticket", "load.semantic", "load.regular"].map((type) => ({ type, version: 1 })),
  });
  await createRule(pool, scope, { connectorId, eventType: "load.critical", recipientId, target: "critical_inbox" });
  await createRule(pool, scope, { connectorId, eventType: "load.ticket", recipientId, target: "ticket", businessField: "caseId" });
  await assessment.configure(scope, connectorId, "load.semantic", true, { fields: ["count"] });
}
const pollingSource = cohort[cohort.length - 1]!;
const stream = "load-mixed";
await pollStore.register(pollingSource.scope, pollingSource.connectorId, stream);
const server = controlServer({
  ingress: inbound, assessments: assessment, poll: pollStore,
  identify: localIdentity(cohort.flatMap(({ scope, connectorId, ingressToken, routerId, routerToken }) => [
    { ...scope, id: connectorId, kind: "connector", connectorId, sha256: digest(ingressToken) },
    { ...scope, id: routerId, kind: "router", sha256: digest(routerToken) },
  ])),
  async ready() { await pool.query("SELECT 1"); },
});
server.listen(0, "127.0.0.1");
await once(server, "listening");
const address = server.address();
assert(address && typeof address === "object");
const controlUrl = `http://127.0.0.1:${address.port}`;
const proposal = JSON.stringify({ disposition: "review", severity: "moderate", confidence: 0.8, evidence: ["count"] });
const harness = await createHarness({ role: "router", provider: "fixture", model: "deterministic", maxTokens: 256 },
  new ScriptedModel(Array.from({ length: Math.ceil(total / 20) }, () => proposal)));
const stop = new AbortController();
const buckets = Array.from({ length: 4 }, (_, lane) => cohort.filter((_, i) => i % 4 === lane));
const failures: unknown[] = [];
const loops = buckets.flatMap((bucket) => [
  consume(bucket, async ({ scope }) => runRuleConsumer(inbound, scope, "attention")),
  consume(bucket, async ({ scope }) => runRuleConsumer(inbound, scope, "routing")),
  consume(bucket, async ({ routerToken }) => runRouterOnce({ controlUrl, token: routerToken, harness, signal: AbortSignal.timeout(10_000) })),
]);

async function consume(bucket: typeof cohort, poll: (target: (typeof cohort)[number]) => Promise<boolean>) {
  while (!stop.signal.aborted) {
    try {
      if (await fairPass(bucket, poll, stop.signal)) continue;
    } catch (error) {
      failures.push(error);
      return;
    }
    await sleep(25);
  }
}

const latencies: number[] = [];
const near = (values: number[], percentile: number) => {
  const ordered = values.toSorted((a, b) => a - b);
  return Math.round((ordered[Math.ceil(ordered.length * percentile) - 1] ?? Infinity) * 10) / 10;
};
let duplicateRequests = 0;
let expectedCritical = 0;
let expectedSemantic = 0;
let expectedTickets = 0;
let polls = 0;
let polledEvents = 0;
let pollGrant: PollGrant | undefined;
const batchLatencies: number[] = [];
const pollHeaders = { authorization: `Bearer ${pollingSource.ingressToken}`, "content-type": "application/json" };
const pollPath = `${controlUrl}/v1/ingress/${pollingSource.connectorId}`;
async function flushBatch(events: SourceEvent[]) {
  const acquire = async () => {
    const lease = await fetch(`${pollPath}/poll-lease`, {
      method: "POST", headers: pollHeaders, body: JSON.stringify({ stream }), signal: AbortSignal.timeout(10_000),
    });
    assert.equal(lease.status, 202);
    return lease.json() as Promise<PollGrant>;
  };
  const batchId = randomUUID();
  pollGrant ??= await acquire();
  let begin = performance.now();
  const send = (grant: PollGrant) => fetch(`${pollPath}/poll-batch`, {
    method: "POST", headers: pollHeaders, signal: AbortSignal.timeout(10_000),
    body: JSON.stringify({ stream, batchId, lease: grant.lease, expected: grant.position, nextCursor: events.at(-1)!.externalId, events }),
  });
  let response = await send(pollGrant);
  if (response.status === 409 && (await response.json()).code === "poll_stale") {
    pollGrant = await acquire();
    begin = performance.now();
    response = await send(pollGrant);
  }
  assert.equal(response.status, 202);
  const receipt = await response.json() as PollReceipt;
  assert.equal(receipt.eventIds.length, events.length);
  pollGrant.position = receipt.position;
  const elapsed = performance.now() - begin;
  latencies.push(elapsed);
  batchLatencies.push(elapsed);
  polls++;
  polledEvents += events.length;
}

try {
  const started = performance.now();
  const pending = new Set<Promise<void>>();
  let pollTail = Promise.resolve();
  let pollBuffer: SourceEvent[] = [];
  for (let i = 0; i < total; i++) {
    const remaining = started + i * (1000 / rate) - performance.now();
    if (remaining > 0) await sleep(remaining);
    const index = i % 20;
    const type = index === 0 ? "load.critical" : index === 1 ? "load.semantic" : index === 2 ? "load.ticket" : "load.regular";
    if (index === 0) expectedCritical++;
    if (index === 1) expectedSemantic++;
    if (index === 2) expectedTickets++;
    const target = cohort[i % 5 === 0 ? 0 : (i * 61 + Math.floor(i / 20)) % cohort.length]!;
    const path = `${controlUrl}/v1/ingress/${target.connectorId}`;
    const input = { externalId: `event-${i}`, type, schemaVersion: 1, payload: { count: i, caseId: "case-" + i } };
    if (i % 10 === 9) {
      pollBuffer.push(input);
      if (pollBuffer.length === 10 || i === total - 1) {
        const events = pollBuffer;
        pollBuffer = [];
        pollTail = pollTail.then(() => flushBatch(events)).catch((error: unknown) => { failures.push(error); });
      }
      continue;
    }
    const headers = { authorization: `Bearer ${target.ingressToken}`, "content-type": "application/json" };
    const send = async () => {
      const begin = performance.now();
      const response = await fetch(path, { method: "POST", headers, body: JSON.stringify(input), signal: AbortSignal.timeout(10_000) });
      assert.equal(response.status, 202);
      const body = await response.json() as { eventId: string };
      latencies.push(performance.now() - begin);
      return body.eventId;
    };
    const task = (async () => {
      if (i % 10 === 0) {
        duplicateRequests++;
        const [first, replay] = await Promise.all([send(), send()]);
        assert.equal(first, replay);
      } else await send();
    })().catch((error: unknown) => { failures.push(error); });
    pending.add(task);
    void task.finally(() => pending.delete(task));
    if (i > 0 && i % (rate * 30) === 0) console.log(JSON.stringify({ submitted: i, ackP95Ms: near(latencies, 0.95), inFlight: pending.size }));
    if (failures.length) throw new AggregateError(failures, "Load pipeline failed");
  }
  await pollTail;
  await Promise.all(pending);
  const injectionMs = performance.now() - started;
  const deadline = performance.now() + 70_000;
  while (true) {
    const [counts] = await pool.execute<RowDataPacket[]>(
      `SELECT (SELECT COUNT(*) FROM event_decisions WHERE tenant_id=UUID_TO_BIN(?)) AS decisions,
              (SELECT COUNT(*) FROM semantic_assessments WHERE tenant_id=UUID_TO_BIN(?) AND status='completed') AS semantic`,
      [tenantId, tenantId],
    );
    if (Number(counts[0]?.decisions) === total * 2 && Number(counts[0]?.semantic) === expectedSemantic) break;
    if (failures.length) throw new AggregateError(failures, "Load pipeline failed");
    assert(performance.now() < deadline, `Backlog did not drain: ${JSON.stringify(counts)}`);
    await sleep(150);
  }
  const [visible] = await pool.execute<RowDataPacket[]>(
    `SELECT TIMESTAMPDIFF(MICROSECOND,e.accepted_at,a.published_at)/1000 AS delayMs
     FROM attention_inbox a JOIN ingress_events e ON e.tenant_id=a.tenant_id AND e.workspace_id=a.workspace_id AND e.id=a.event_id
     WHERE a.tenant_id=UUID_TO_BIN(?)`, [tenantId],
  );
  const [tickets] = await pool.execute<RowDataPacket[]>("SELECT COUNT(*) AS count FROM tickets WHERE tenant_id=UUID_TO_BIN(?)", [tenantId]);
  assert.equal(visible.length, expectedCritical);
  assert.equal(Number(tickets[0]?.count), expectedTickets);
  assert.equal(polledEvents, total / 10);
  assert.equal(latencies.length, total - polledEvents + duplicateRequests + polls);
  const summary = {
    uniqueEvents: total, ratePerSecond: rate, durationSeconds: duration, workspaces: cohort.length,
    duplicateRequests, polls, polledEvents, pollAckP95Ms: near(batchLatencies, 0.95), expectedCritical, expectedTickets, modelAssessments: expectedSemantic,
    ackP95Ms: near(latencies, 0.95), criticalP99Ms: near(visible.map((item) => Number(item.delayMs)), 0.99),
    drainAfterInputMs: Math.round(performance.now() - started - injectionMs),
  };
  console.log(JSON.stringify(summary));
  assert(summary.ackP95Ms <= 500, "ACK p95 exceeded the trial target");
  assert(summary.criticalP99Ms <= 5_000, "Critical visibility p99 exceeded the trial target");
} finally {
  stop.abort();
  await Promise.all(loops);
  await harness.dispose();
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  await pool.end();
}
