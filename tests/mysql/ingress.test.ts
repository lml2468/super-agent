import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { after, before, test } from "node:test";
import type { RowDataPacket } from "mysql2/promise";
import { localIdentity } from "../../apps/control/src/http/local-identity.ts";
import { controlServer } from "../../apps/control/src/http/server.ts";
import { migrate } from "../../apps/control/src/migrate.ts";
import { IngressStore } from "../../apps/control/src/modules/ingress/store.ts";
import { createRule, readInbox, runRuleConsumer } from "../../apps/control/src/modules/routing/rules.ts";
import { TicketRuntime } from "../../apps/control/src/modules/execution/runtime.ts";
import { EvaluationStore } from "../../apps/control/src/modules/evaluation/store.ts";
import { AssessmentStore } from "../../apps/control/src/modules/routing/assessment.ts";
import { mysqlPool } from "../../apps/control/src/platform/mysql.ts";

const dbUrl = process.env.SUPER_AGENT_TEST_DATABASE_URL;
if (!dbUrl) throw new Error("Configure an isolated MySQL 8.4 database with SUPER_AGENT_TEST_DATABASE_URL");
const pool = mysqlPool(dbUrl);
const inbound = new IngressStore(pool);

before(async () => {
  const [versions] = await pool.query<Array<RowDataPacket & { version: string }>>("SELECT VERSION() AS version");
  assert.match(versions[0]?.version ?? "", /^8\.4\./);
  await migrate(dbUrl);
  await migrate(dbUrl);
});

after(() => pool.end());

const event = { externalId: "evt-001", type: "monitor.alert", schemaVersion: 1, payload: { severity: "critical", source: "simulator" } };

async function connector() {
  const scope = { tenantId: randomUUID(), workspaceId: randomUUID() };
  const connectorId = randomUUID();
  await inbound.register(scope, connectorId, "Test connector");
  return { scope, connectorId };
}

async function mysqlUtcNow(): Promise<string> {
  const [[time]] = await pool.query<Array<RowDataPacket & { utc: string }>>(
    "SELECT DATE_FORMAT(UTC_TIMESTAMP(6), '%Y-%m-%dT%H:%i:%s.%fZ') AS utc",
  );
  assert(time);
  return time.utc;
}

test("authentic HTTP retry, concurrent duplicate acceptance and both work obligations", async () => {
  const { scope, connectorId } = await connector();
  const token = randomUUID();
  const server = controlServer({
    ingress: inbound,
    identify: localIdentity([{
      ...scope, id: randomUUID(), connectorId, kind: "connector",
      sha256: createHash("sha256").update(token).digest("hex"),
    }]),
    async ready() { await pool.query("SELECT 1"); },
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const address = server.address();
    assert(address && typeof address === "object");
    const origin = `http://127.0.0.1:${address.port}`;
    const headers = { authorization: "Bearer " + token, "content-type": "application/json" };
    const post = (id: string, payload: unknown) => fetch(`${origin}/v1/ingress/${id}`, {
      method: "POST", headers, body: JSON.stringify(payload),
    });
    assert.equal((await post(randomUUID(), event)).status, 404);
    const replies = await Promise.all(Array.from({ length: 8 }, () => post(connectorId, event)));
    assert.deepEqual(replies.map((reply) => reply.status), Array(8).fill(202));
    const receipts = await Promise.all(replies.map((reply) => reply.json() as Promise<{ eventId: string }>));
    assert.equal(new Set(receipts.map((receipt) => receipt.eventId)).size, 1);
    assert.equal((await post(connectorId, { ...event, payload: { severity: "normal" } })).status, 409);
    const attention = await inbound.claim(scope, "attention");
    assert.ok(attention);
    assert.equal(attention.eventId, receipts[0]?.eventId);
    await inbound.complete(scope, attention, "critical_inbox", { rule: "security_maintenance" });
    await inbound.complete(scope, attention, "critical_inbox", { rule: "security_maintenance" });
    await assert.rejects(() => inbound.complete(scope, attention, "silent", {}), { status: 409 });
    assert.equal(await inbound.claim(scope, "attention"), undefined);
    const routing = await inbound.claim(scope, "routing");
    assert.ok(routing);
    assert.equal(routing.eventId, attention.eventId);
    await inbound.complete(scope, routing, "no_ticket", {});
    assert.equal(await inbound.claim(scope, "routing"), undefined);
  } finally {
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
});

test("expired claimant cannot complete a decision and re-claim keeps the original event", async () => {
  const { scope, connectorId } = await connector();
  const { eventId } = await inbound.accept(scope, connectorId, event);
  const old = await inbound.claim(scope, "attention");
  assert.ok(old);
  await pool.execute(
    "UPDATE event_work SET claim_until=TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(6)) WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)",
    [scope.tenantId, scope.workspaceId, old.id],
  );
  await assert.rejects(() => inbound.complete(scope, old, "late", null), { status: 409 });
  const recover = await inbound.claim(scope, "attention");
  assert.ok(recover);
  assert.equal(recover.eventId, eventId);
  assert.equal(recover.id, old.id);
  assert.notEqual(recover.claimId, old.claimId);
  await assert.rejects(() => inbound.complete(scope, old, "fenced", null), { status: 409 });
  await inbound.complete(scope, recover, "recovered", null);
});

test("a scoped administrator can enroll a provider-neutral connector without granting undeclared events or writes", async () => {
  const { PollStore } = await import("../../apps/control/src/modules/ingress/poll-store.ts");
  const { Schedules } = await import("../../apps/control/src/modules/schedules/store.ts");
  const { EffectStore } = await import("../../apps/control/src/modules/effects/store.ts");
  const scope = { tenantId: randomUUID(), workspaceId: randomUUID() };
  const connectorId = randomUUID();
  const admin = { ...scope, id: randomUUID(), kind: "admin" as const };
  const source = { ...scope, id: randomUUID(), connectorId, kind: "connector" as const };
  const credentials = [admin, source].map((principal) => ({ principal, token: randomUUID() }));
  const effects = new EffectStore(pool, { async generation() { return "fixture"; } });
  const server = controlServer({
    ingress: inbound,
    admin: { ingress: inbound, effects, poll: new PollStore(pool, inbound), schedules: new Schedules(pool, inbound),
      createRule: (scope, input) => createRule(pool, scope, input) },
    identify: localIdentity(credentials.map(({ principal, token }) => ({
      ...principal, sha256: createHash("sha256").update(token).digest("hex"),
    }))),
    async ready() { await pool.query("SELECT 1"); },
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const address = server.address();
    assert(address && typeof address === "object");
    const request = (method: string, path: string, identity: number, body: unknown) => fetch(`http://127.0.0.1:${address.port}${path}`, {
      method, headers: { authorization: `Bearer ${credentials[identity]!.token}`, "content-type": "application/json" },
      body: JSON.stringify(body),
    });
    const payload = { name: "Receiving dock", manifest: { version: 1, modes: ["queue"], inputs: [{ type: event.type, version: 1 }], effects: [] } };
    const path = `/v1/admin/connectors/${connectorId}`;
    assert.equal((await request("PUT", path, 1, payload)).status, 403);
    assert.equal((await request("PUT", path, 0, payload)).status, 202);
    assert.equal((await request("PUT", path, 0, payload)).status, 202);
    assert.equal((await request("PUT", path, 0, { ...payload, manifest: { ...payload.manifest, modes: ["push"] } })).status, 409);
    assert.equal((await request("POST", `/v1/ingress/${connectorId}`, 1, { ...event, schemaVersion: 2 })).status, 422);
    assert.equal((await request("POST", `/v1/ingress/${connectorId}`, 1, event)).status, 202);
    assert.equal((await request("POST", "/v1/admin/effect-permissions", 0, {
      connectorId, version: 1, capability: "artifact.publish", target: "external",
    })).status, 422);
    assert.equal((await request("POST", `/v1/connectors/${connectorId}/disconnect`, 0, {})).status, 202);
    assert.equal((await request("PUT", path, 0, payload)).status, 409);
    assert.equal((await request("POST", `/v1/ingress/${connectorId}`, 1, event)).status, 403);
  } finally {
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
});

test("failed work insertion rolls back event and allows a later retry", async () => {
  const { scope, connectorId } = await connector();
  // The fixture rejects inserts only for this fresh tenant and needs no server-level privileges.
  const tenantHex = scope.tenantId.replaceAll("-", "");
  await pool.query(`ALTER TABLE event_work ADD CONSTRAINT test_fail_event_work CHECK (tenant_id <> X'${tenantHex}')`);
  try {
    await assert.rejects(() => inbound.accept(scope, connectorId, event), /test_fail_event_work/);
    const [rows] = await pool.execute<Array<RowDataPacket & { total: string }>>(
      "SELECT COUNT(*) AS total FROM ingress_events WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)",
      [scope.tenantId, scope.workspaceId],
    );
    assert.equal(Number(rows[0]?.total), 0);
  } finally {
    await pool.query("ALTER TABLE event_work DROP CHECK test_fail_event_work");
  }
  const accepted = await inbound.accept(scope, connectorId, event);
  assert.ok(accepted.eventId);
});

test("a registered critical rule reaches only its recipient with routing stopped", async () => {
  const { scope, connectorId } = await connector();
  const recipientId = randomUUID();
  await createRule(pool, scope, { connectorId, eventType: event.type, recipientId, target: "critical_inbox" });
  const issued = await inbound.accept(scope, connectorId, event);
  assert.equal(await runRuleConsumer(inbound, scope, "attention"), true);
  assert.equal(await runRuleConsumer(inbound, scope, "attention"), false);
  const items = await readInbox(pool, { ...scope, id: recipientId });
  assert.equal(items[0]?.eventId, issued.eventId);
  assert.deepEqual(await readInbox(pool, { ...scope, id: randomUUID() }), []);
  assert.deepEqual(await readInbox(pool, { ...scope, workspaceId: randomUUID(), id: recipientId }), []);
  const [tickets] = await pool.execute<RowDataPacket[]>(
    "SELECT id FROM tickets WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)",
    [scope.tenantId, scope.workspaceId],
  );
  assert.deepEqual(tickets, []);
  assert.equal((await inbound.claim(scope, "routing"))?.eventId, issued.eventId);
});

test("feedback respects recipient scope and historical replay cannot create work or notices", async () => {
  const { scope, connectorId } = await connector();
  const user = { ...scope, id: randomUUID(), kind: "user" as const };
  const admin = { ...scope, id: randomUUID(), kind: "admin" as const };
  const other = { ...user, workspaceId: randomUUID() };
  const credentials = [user, admin, other].map((principal) => ({ principal, token: randomUUID() }));
  await createRule(pool, scope, { connectorId, eventType: event.type, recipientId: user.id, target: "critical_inbox" });
  const accepted = await inbound.accept(scope, connectorId, event);
  const [time] = await pool.query<Array<RowDataPacket & { cut: string }>>(
    "SELECT DATE_FORMAT(UTC_TIMESTAMP(6), '%Y-%m-%dT%H:%i:%s.%fZ') AS cut",
  );
  assert(time[0]);
  await runRuleConsumer(inbound, scope, "attention");
  const evaluation = new EvaluationStore(pool);
  const server = controlServer({
    ingress: inbound, evaluation,
    identify: localIdentity(credentials.map(({ principal, token }) => ({
      ...principal, sha256: createHash("sha256").update(token).digest("hex"),
    }))),
    async ready() { await pool.query("SELECT 1"); },
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const address = server.address();
    assert(address && typeof address === "object");
    const post = (path: string, identity: number, body: unknown) => fetch(`http://127.0.0.1:${address.port}${path}`, {
      method: "POST",
      headers: { authorization: `Bearer ${credentials[identity]!.token}`, "content-type": "application/json" },
      body: JSON.stringify(body),
    });
    const feedback = { eventId: accepted.eventId, commandId: randomUUID(), kind: "seen", reason: "Reviewed" };
    assert.equal((await post("/v1/feedback", 0, feedback)).status, 202);
    assert.equal((await post("/v1/feedback", 0, feedback)).status, 202);
    assert.equal((await post("/v1/feedback", 0, { ...feedback, reason: "Different" })).status, 409);
    assert.equal((await post("/v1/feedback", 2, feedback)).status, 404);

    const historical = { cutoffStart: "2020-01-01T00:00:00Z", cutoffEnd: time[0].cut, criticalTypes: [] };
    assert.equal((await post("/v1/replays", 0, historical)).status, 403);
    const early = await post("/v1/replays", 1, historical);
    assert.equal(early.status, 201);
    assert.equal((await early.json()).previousUnsettled, 1);
    const late = await post("/v1/replays", 1, { ...historical, cutoffEnd: new Date(Date.now() + 1000).toISOString() });
    assert.equal(late.status, 201);
    assert.equal((await late.json()).wouldSuppress, 1);
    assert.equal((await readInbox(pool, user)).length, 1);
    assert.equal((await inbound.claim(scope, "routing"))?.eventId, accepted.eventId);
    const [counts] = await pool.execute<RowDataPacket[]>(
      `SELECT (SELECT COUNT(*) FROM attention_feedback WHERE tenant_id=UUID_TO_BIN(?)) AS feedback,
              (SELECT COUNT(*) FROM tickets WHERE tenant_id=UUID_TO_BIN(?)) AS tickets,
              (SELECT COUNT(*) FROM notice_deliveries WHERE tenant_id=UUID_TO_BIN(?)) AS notices`,
      [scope.tenantId, scope.tenantId, scope.tenantId],
    );
    assert.deepEqual(Object.fromEntries(Object.entries(counts[0]!).map(([name, count]) => [name, Number(count)])),
      { feedback: 1, tickets: 0, notices: 0 });
  } finally {
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
});

test("the real DSH router sees only admitted fields and cannot turn a recommendation into authority", async () => {
  const { createHarness } = await import("../../apps/dsh-host/src/run.ts");
  const { runRouterOnce } = await import("../../apps/dsh-host/src/router.ts");
  const { ScriptedModel } = await import("../../apps/dsh-host/test/scripted-model.ts");
  const { scope, connectorId } = await connector();
  const router = { ...scope, id: randomUUID(), kind: "router" as const };
  const admin = { ...scope, id: randomUUID(), kind: "admin" as const };
  const owner = { ...scope, id: randomUUID(), kind: "user" as const };
  const credentials = [router, admin, owner].map((principal) => ({ principal, token: randomUUID() }));
  const assessments = new AssessmentStore(pool);
  await createRule(pool, scope, { connectorId, eventType: event.type, recipientId: owner.id, target: "critical_inbox" });
  const server = controlServer({
    ingress: inbound, assessments,
    identify: localIdentity(credentials.map(({ principal, token }) => ({
      ...principal, sha256: createHash("sha256").update(token).digest("hex"),
    }))),
    async ready() { await pool.query("SELECT 1"); },
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const proposal = { disposition: "review" as const, severity: "high" as const, confidence: 0.99, evidence: ["count"] };
  const model = new ScriptedModel([JSON.stringify(proposal)]);
  const harness = await createHarness({ role: "router", provider: "fixture", model: "deterministic", maxTokens: 256 }, model);
  try {
    const address = server.address();
    assert(address && typeof address === "object");
    const controlUrl = `http://127.0.0.1:${address.port}`;
    const call = (path: string, method: string, identity: number, body?: unknown) => fetch(controlUrl + path, {
      method, headers: { authorization: `Bearer ${credentials[identity]!.token}`, "content-type": "application/json" },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    const configuration = `/v1/connectors/${connectorId}/semantic/${event.type}`;
    assert.equal((await call(configuration, "PUT", 2, { fields: ["count"] })).status, 403);
    assert.equal((await call(configuration, "PUT", 1, { fields: ["count"] })).status, 202);
    const applied = await inbound.accept(scope, connectorId, { ...event, payload: { count: 21, privateNotes: "secret-case-note" } });
    await runRuleConsumer(inbound, scope, "attention");
    assert.equal((await readInbox(pool, owner))[0]?.eventId, applied.eventId);
    await runRuleConsumer(inbound, scope, "routing");
    assert.equal((await call("/internal/v1/assessments/claim", "POST", 2)).status, 403);
    assert(await runRouterOnce({ controlUrl, token: credentials[0]!.token, harness, signal: AbortSignal.timeout(3000) }));
    const input = JSON.stringify(model.received[0]?.messages);
    assert.match(input, /count/);
    assert.doesNotMatch(input, /secret-case-note|privateNotes/);
    const [saved] = await pool.execute<RowDataPacket[]>(
      "SELECT status,assessment,facts FROM semantic_assessments WHERE tenant_id=UUID_TO_BIN(?) AND event_id=UUID_TO_BIN(?)",
      [scope.tenantId, applied.eventId],
    );
    assert.equal(saved[0]?.status, "completed");
    assert.deepEqual(saved[0]?.assessment, proposal);
    assert.deepEqual(saved[0]?.facts, {});

    await inbound.accept(scope, connectorId, { ...event, externalId: "second", payload: { count: 22 } });
    await runRuleConsumer(inbound, scope, "routing");
    const claim = await assessments.claim(router);
    assert(claim);
    await assert.rejects(assessments.complete(router, claim.eventId, claim.claimId, { ...proposal, evidence: ["privateNotes"] }), { status: 422 });
    assert.equal((await call(configuration, "DELETE", 1)).status, 202);
    await assert.rejects(assessments.complete(router, claim.eventId, claim.claimId, proposal), { status: 409 });
    assert.equal(await assessments.claim(router), null);
    const [work] = await pool.execute<RowDataPacket[]>(
      `SELECT (SELECT COUNT(*) FROM tickets WHERE tenant_id=UUID_TO_BIN(?)) AS tickets,
              (SELECT COUNT(*) FROM notice_deliveries WHERE tenant_id=UUID_TO_BIN(?)) AS notices`,
      [scope.tenantId, scope.tenantId],
    );
    assert.equal(Number(work[0]?.tickets), 0);
    assert.equal(Number(work[0]?.notices), 0);
  } finally {
    await harness.dispose();
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
});

test("two distinct eligible events merge into one ticket, mandate and first turn", async () => {
  const { scope, connectorId } = await connector();
  const recipientId = randomUUID();
  await createRule(pool, scope, {
    connectorId, eventType: "ledger.due", recipientId, target: "ticket", businessField: "month",
  });
  await Promise.all(["first", "second"].map((externalId) => inbound.accept(scope, connectorId, {
    externalId,
    type: "ledger.due",
    schemaVersion: 1,
    payload: { month: "2026-11" },
  })));
  const firstPass = await Promise.all([
    runRuleConsumer(inbound, scope, "routing"),
    runRuleConsumer(inbound, scope, "routing"),
  ]);
  // A SKIP LOCKED scan can find no available row while another transaction holds it.
  const followUp = await runRuleConsumer(inbound, scope, "routing");
  assert.equal(firstPass.filter(Boolean).length + Number(followUp), 2);
  assert.equal(await runRuleConsumer(inbound, scope, "routing"), false);
  for (const table of ["tickets", "ticket_mandates", "ticket_turns"]) {
    const [rows] = await pool.execute<RowDataPacket[]>(
      `SELECT COUNT(*) AS total FROM ${table} WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)`,
      [scope.tenantId, scope.workspaceId],
    );
    assert.equal(Number(rows[0]?.total), 1, table);
  }
  assert.deepEqual(await readInbox(pool, { ...scope, id: recipientId }), []);
});

test("a new authorized fact can continue a completed ticket without exposing unadmitted source fields", async () => {
  const { scope, connectorId } = await connector();
  const owner = { ...scope, id: randomUUID() };
  await createRule(pool, scope, { connectorId, eventType: event.type, recipientId: owner.id, target: "ticket",
    businessField: "case", contextFields: ["balance"] });
  const accept = async (externalId: string, balance: number) => {
    const receipt = await inbound.accept(scope, connectorId, { ...event, externalId, payload: { case: "receipt", balance, private: "restricted" } });
    assert(await runRuleConsumer(inbound, scope, "routing"));
    return receipt.eventId;
  };
  await accept("begin", 10);
  const runtime = new TicketRuntime(pool);
  const before = await runtime.claim(scope, randomUUID());
  assert(before);
  assert.deepEqual((await runtime.readAttemptContext(scope, before)).inputs[0]?.facts, { balance: 10 });
  const eventId = await accept("next", 18);
  assert.equal(await runtime.claim(scope, randomUUID()), undefined);
  const output = { posted: 10 };
  const outputId = randomUUID();
  await runtime.submitOutput(scope, before, outputId, output);
  const { hashJson } = await import("../../packages/internal-protocol/src/digest.ts");
  await runtime.verifyOutput(owner, outputId, randomUUID(), hashJson(output).toString("hex"), "accepted", "Validated the source total");
  const after = await runtime.claim(scope, randomUUID());
  assert(after && after.ticketId === before.ticketId && after.turnId !== before.turnId);
  const context = await runtime.readAttemptContext(scope, after);
  assert.deepEqual(context.inputs[0], { eventId, type: event.type, facts: { balance: 18 } });
  assert.doesNotMatch(JSON.stringify(context), /restricted/);
  const secondId = randomUUID();
  const second = { posted: 18 };
  await runtime.submitOutput(scope, after, secondId, second);
  await runtime.verifyOutput(owner, secondId, randomUUID(), hashJson(second).toString("hex"), "accepted", "Validated the update");
  assert.equal(await runtime.claim(scope, randomUUID()), undefined);
  await accept("later", 23);
  assert.equal((await runtime.claim(scope, randomUUID()))?.ticketId, before.ticketId);
});

async function queuedTicket() {
  const { scope, connectorId } = await connector();
  const owner = { ...scope, id: randomUUID() };
  await createRule(pool, scope, {
    connectorId, eventType: "ledger.due", recipientId: owner.id, target: "ticket", businessField: "month",
  });
  await inbound.accept(scope, connectorId, {
    externalId: "one-month", type: "ledger.due", schemaVersion: 1, payload: { month: "2026-11" },
  });
  assert.equal(await runRuleConsumer(inbound, scope, "routing"), true);
  return { scope, owner, runtime: new TicketRuntime(pool) };
}

test("withdrawn source tickets cannot fill the claim window ahead of eligible work", async () => {
  const { scope, connectorId } = await connector();
  const recipientId = randomUUID();
  await createRule(pool, scope, { connectorId, eventType: event.type, recipientId, target: "ticket", businessField: "case" });
  for (let i = 0; i < 17; i++) {
    await inbound.accept(scope, connectorId, { ...event, externalId: `withdrawn-${i}`, payload: { case: `withdrawn-${i}` } });
    assert(await runRuleConsumer(inbound, scope, "routing"));
  }
  await inbound.disconnect(scope, connectorId);
  const live = randomUUID();
  await inbound.register(scope, live, "Active source");
  await createRule(pool, scope, { connectorId: live, eventType: event.type, recipientId, target: "ticket", businessField: "case" });
  await inbound.accept(scope, live, { ...event, externalId: "live", payload: { case: "eligible" } });
  assert(await runRuleConsumer(inbound, scope, "routing"));
  const runtime = new TicketRuntime(pool);
  const attempt = await runtime.claim(scope, randomUUID());
  assert(attempt);
  assert.equal((await runtime.readAttemptContext(scope, attempt)).businessKey, "eligible");
});

test("a restart cannot give a stalled turn fresh attempts after its durable budget is used", async () => {
  const { scope, owner } = await queuedTicket();
  const runtime = new TicketRuntime(pool, undefined, 1);
  const attempt = await runtime.claim(scope, randomUUID());
  assert(attempt);
  await pool.execute(
    "UPDATE ticket_leases SET until_at=TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(6)) WHERE tenant_id=UUID_TO_BIN(?) AND ticket_id=UUID_TO_BIN(?)",
    [scope.tenantId, attempt.ticketId],
  );
  assert.equal(await new TicketRuntime(pool, undefined, 1).claim(scope, randomUUID()), undefined);
  const { ticketView } = await import("../../apps/control/src/modules/execution/timeline.ts");
  assert.equal((await ticketView(pool, owner, attempt.ticketId)).turns[0]?.state, "failed");
});

test("response restores the original turn after the worker releases its lease", async () => {
  const { scope, owner, runtime } = await queuedTicket();
  const first = await runtime.claim(scope, randomUUID());
  assert.ok(first);
  assert.equal(await runtime.claim(scope, randomUUID()), undefined);
  const request = {
    id: randomUUID(),
    prompt: "Confirm the ledger period",
    checkpoint: { accountCount: 12 },
    deadlineAt: new Date(Math.ceil(Date.now() / 1000) * 1000 + 60_000).toISOString(),
  };
  await runtime.yieldForReply(scope, first, request);
  await runtime.yieldForReply(scope, first, request);
  const changedDeadline = new Date(Date.parse(request.deadlineAt) + 1).toISOString();
  await assert.rejects(() => runtime.yieldForReply(scope, first, { ...request, deadlineAt: changedDeadline }), {
    code: "wait_conflict",
  });
  assert.equal(await runtime.claim(scope, randomUUID()), undefined);
  const command = randomUUID();
  await assert.rejects(() => runtime.answer({ ...owner, id: randomUUID() }, request.id, command, "1", "November"), { status: 404 });
  await runtime.answer(owner, request.id, command, "1", "November");
  await runtime.answer(owner, request.id, command, "1", "November");
  await assert.rejects(() => runtime.answer(owner, request.id, command, "1", "December"), { status: 409 });
  const resumed = await runtime.claim(scope, randomUUID());
  assert.ok(resumed);
  assert.equal(resumed.turnId, first.turnId);
  assert.notEqual(resumed.attemptId, first.attemptId);
  assert.equal(resumed.epoch, "2");
  assert.deepEqual(await runtime.loadResolvedWait(scope, resumed.turnId), {
    id: request.id, state: "answered", checkpoint: request.checkpoint, answer: "November",
  });
});

test("an expired attempt cannot submit progress and a due clarification wakes one turn", async () => {
  const { scope, owner, runtime } = await queuedTicket();
  const first = await runtime.claim(scope, randomUUID());
  assert.ok(first);
  const params = [scope.tenantId, scope.workspaceId];
  await pool.execute(
    `UPDATE ticket_leases SET until_at=TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(6))
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND ticket_id=UUID_TO_BIN(?)`,
    [...params, first.ticketId],
  );
  const replacement = await runtime.claim(scope, randomUUID());
  assert.ok(replacement);
  const request = {
    id: randomUUID(), prompt: "Review the draft", checkpoint: null,
    deadlineAt: new Date(Date.now() + 60_000).toISOString(),
  };
  await assert.rejects(() => runtime.yieldForReply(scope, first, request), { status: 409 });
  await runtime.yieldForReply(scope, replacement, request);
  await pool.execute(
    `UPDATE turn_waits SET deadline_at=TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(6))
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
    [...params, request.id],
  );
  await assert.rejects(() => runtime.answer(owner, request.id, randomUUID(), "1", "Late"), { status: 409 });
  const expires = await Promise.all([runtime.expireNext(scope), runtime.expireNext(scope)]);
  assert.equal(expires.filter(Boolean).length, 1);
  const resumed = await runtime.claim(scope, randomUUID());
  assert.equal(resumed?.turnId, first.turnId);
  assert.equal((await runtime.loadResolvedWait(scope, first.turnId))?.state, "timed_out");
});

test("an authenticated DSH worker can stop for a reply, restart, and submit an independently verified draft", async () => {
  const { scope, owner, runtime } = await queuedTicket();
  const { createHarness } = await import("../../apps/dsh-host/src/run.ts");
  const { runWorkerOnce } = await import("../../apps/dsh-host/src/worker.ts");
  const { ScriptedModel } = await import("../../apps/dsh-host/test/scripted-model.ts");
  const workerToken = randomUUID();
  const userToken = randomUUID();
  const workerId = randomUUID();
  const server = controlServer({
    ingress: inbound,
    identify: localIdentity([
      { ...scope, id: workerId, kind: "worker", sha256: createHash("sha256").update(workerToken).digest("hex") },
      { ...owner, kind: "user", sha256: createHash("sha256").update(userToken).digest("hex") },
    ]),
    async ready() { await pool.query("SELECT 1"); },
    runtime,
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const address = server.address();
    assert(address && typeof address === "object");
    const controlUrl = `http://127.0.0.1:${address.port}`;
    const profile = { role: "worker", provider: "fixture", model: "deterministic", maxTokens: 256 } as const;
    const firstModel = new ScriptedModel([JSON.stringify({
      kind: "clarify", question: "Which account should the draft cover?", checkpoint: { prepared: ["ledger"] },
    })]);
    const runOptions = { controlUrl, token: workerToken, replyWindowMs: 60_000, signal: AbortSignal.timeout(15_000) };
    const first = await createHarness(profile, firstModel);
    try {
      assert.equal(await runWorkerOnce({ ...runOptions, harness: first }), "waiting");
    } finally {
      await first.dispose();
    }
    const [waits] = await pool.execute<RowDataPacket[]>(
      `SELECT BIN_TO_UUID(id) AS id FROM turn_waits WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)`,
      [scope.tenantId, scope.workspaceId],
    );
    assert.equal(waits.length, 1);
    const send = (path: string, token: string, body: unknown) => fetch(controlUrl + path, {
      method: "POST", headers: { authorization: "Bearer " + token, "content-type": "application/json" },
      body: JSON.stringify(body),
    });
    const reply = { commandId: randomUUID(), expectedRevision: "1", answer: "Account A" };
    assert.equal((await send(`/v1/response-requests/${waits[0]!.id}/reply`, workerToken, reply)).status, 403);
    assert.equal((await send(`/v1/response-requests/${waits[0]!.id}/reply`, userToken, reply)).status, 202);

    const secondModel = new ScriptedModel([JSON.stringify({ kind: "output", document: { account: "Account A" } })]);
    const resumed = await createHarness(profile, secondModel);
    try {
      assert.equal(await runWorkerOnce({ ...runOptions, harness: resumed }), "output");
    } finally {
      await resumed.dispose();
    }
    assert.match(JSON.stringify(secondModel.received[0]?.messages), /Account A/);
    assert.match(JSON.stringify(secondModel.received[0]?.messages), /prepared/);
    const [outputs] = await pool.execute<RowDataPacket[]>(
      `SELECT BIN_TO_UUID(o.id) AS id,LOWER(HEX(o.digest)) AS digest,t.state
       FROM ticket_outputs o JOIN ticket_turns t ON t.tenant_id=o.tenant_id AND t.workspace_id=o.workspace_id AND t.id=o.turn_id
       WHERE o.tenant_id=UUID_TO_BIN(?) AND o.workspace_id=UUID_TO_BIN(?)`,
      [scope.tenantId, scope.workspaceId],
    );
    assert.equal(outputs[0]?.state, "waiting");
    const verification = { verificationId: randomUUID(), digest: outputs[0]?.digest, verdict: "accepted", evidence: "Fixture account matched" };
    const outputPath = `/v1/outputs/${outputs[0]!.id}/verification`;
    assert.equal((await send(outputPath, userToken, { ...verification, digest: "0".repeat(64) })).status, 409);
    assert.equal((await send(outputPath, userToken, verification)).status, 202);
    assert.equal((await send(outputPath, userToken, verification)).status, 202);
    const [turns] = await pool.execute<RowDataPacket[]>(
      "SELECT state FROM ticket_turns WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)",
      [scope.tenantId, scope.workspaceId],
    );
    assert.equal(turns[0]?.state, "completed");
  } finally {
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
});

async function preparedPublication() {
  const { scope, owner, runtime } = await queuedTicket();
  const attempt = await runtime.claim(scope, randomUUID());
  assert.ok(attempt);
  const outputId = randomUUID();
  const artifact = { body: "Verified simulated reconciliation" };
  await runtime.submitOutput(scope, attempt, outputId, artifact);
  const { hashJson } = await import("../../apps/control/src/platform/digest.ts");
  await runtime.verifyOutput(owner, outputId, randomUUID(), hashJson(artifact).toString("hex"), "accepted", "Evidence matched");
  const connectorId = randomUUID();
  await inbound.register(scope, connectorId, "Simulated publisher");
  const { EffectStore } = await import("../../apps/control/src/modules/effects/store.ts");
  let generation = "gen-1";
  const effects = new EffectStore(pool, { async generation() { return generation; } });
  const permissionId = await effects.allow(scope, { connectorId, capability: "artifact.publish", version: 1, target: "simulated-output" });
  const input = {
    outputId, permissionId, slot: "final-artifact",
    expiresAt: new Date(Date.now() + 60_000).toISOString(),
  };
  return { scope, owner, identity: { ...scope, connectorId }, effects, input, setGeneration(value: string) { generation = value; } };
}

test("early and late provider outcomes settle one durable wait each on the same follow-up turn", async () => {
  const { scope, connectorId } = await connector();
  const owner = { ...scope, id: randomUUID() };
  await createRule(pool, scope, { connectorId, eventType: event.type, recipientId: owner.id, target: "ticket", businessField: "case" });
  const accept = async (externalId: string) => {
    await inbound.accept(scope, connectorId, { ...event, externalId, payload: { case: "durable" } });
    assert(await runRuleConsumer(inbound, scope, "routing"));
  };
  await accept("initial");
  const runtime = new TicketRuntime(pool);
  const draftAttempt = await runtime.claim(scope, randomUUID());
  assert(draftAttempt);
  const document = { verified: true };
  const outputId = randomUUID();
  const { hashJson } = await import("../../packages/internal-protocol/src/digest.ts");
  await runtime.submitOutput(scope, draftAttempt, outputId, document);
  await runtime.verifyOutput(owner, outputId, randomUUID(), hashJson(document).toString("hex"), "accepted", "Draft verified");
  const providerId = randomUUID();
  const executor = { ...scope, connectorId: providerId };
  await inbound.register(scope, providerId, "Effect wait fixture");
  const { EffectStore } = await import("../../apps/control/src/modules/effects/store.ts");
  const effects = new EffectStore(pool, { async generation() { return "effect-wait"; } });
  const permissionId = await effects.allow(scope, { connectorId: providerId, capability: "fixture.write", target: "test", version: 1 });
  const deadlineAt = new Date(Date.now() + 60_000).toISOString();
  const action = async (slot: string) => {
    const proposed = await effects.propose(owner, { outputId, permissionId, slot, expiresAt: deadlineAt });
    const executionId = await effects.approve(owner, proposed.actionId, proposed.digest);
    const permit = await effects.commitDispatch(scope, proposed.actionId);
    assert(permit && await effects.consume(executor, proposed.actionId, permit));
    return { actionId: proposed.actionId, executionId };
  };
  const early = await action("early");
  const late = await action("late");
  const record = ({ actionId, executionId }: typeof early) => effects.record(executor, actionId, executionId, {
    id: randomUUID(), outcome: "applied", evidence: "Fixture proved the write",
  });
  await record(early);
  await accept("follow-up");
  const followup = await runtime.claim(scope, randomUUID());
  assert(followup && followup.ticketId === draftAttempt.ticketId && followup.turnId !== draftAttempt.turnId);
  const firstWait = { id: randomUUID(), prompt: "Await provider", deadlineAt, checkpoint: { stage: 1 }, actionId: early.actionId };
  await runtime.yieldForReply(scope, followup, firstWait);
  await assert.rejects(runtime.answer(owner, firstWait.id, randomUUID(), "1", "Fake receipt"), { code: "effect_evidence_required" });
  const outcomes = await Promise.all([runtime.resolveNextEffectWait(scope), runtime.resolveNextEffectWait(scope)]);
  assert.equal(outcomes.filter(Boolean).length, 1);
  const resumed = await runtime.claim(scope, randomUUID());
  assert(resumed && resumed.turnId === followup.turnId);
  assert.deepEqual(JSON.parse((await runtime.readAttemptContext(scope, resumed)).resolved!.answer!), { ...early, effect: "applied" });
  const secondWait = { ...firstWait, id: randomUUID(), checkpoint: { stage: 2 }, actionId: late.actionId };
  await runtime.yieldForReply(scope, resumed, secondWait);
  await assert.rejects(runtime.yieldForReply(scope, resumed, { ...secondWait, actionId: early.actionId }), { code: "wait_conflict" });
  assert.equal(await runtime.resolveNextEffectWait(scope), false);
  await record(late);
  assert(await runtime.resolveNextEffectWait(scope));
  assert.equal(await runtime.resolveNextEffectWait(scope), false);
  const final = await runtime.claim(scope, randomUUID());
  assert(final && final.turnId === followup.turnId);
  assert.deepEqual(JSON.parse((await runtime.readAttemptContext(scope, final)).resolved!.answer!), { ...late, effect: "applied" });
});

test("approved publication consumes one permit and resolves a lost receipt without re-sending", async () => {
  const { effects, owner, identity, input, scope } = await preparedPublication();
  const { publishOnce, reconcilePublication } = await import("../../apps/connector-host/src/publish.ts");
  const proposal = await effects.propose(owner, input);
  assert.deepEqual(await effects.propose(owner, input), proposal);
  assert.equal(await effects.commitDispatch(scope, proposal.actionId), undefined);
  await assert.rejects(() => effects.approve(owner, proposal.actionId, "0".repeat(64)), { status: 409 });
  const executionId = await effects.approve(owner, proposal.actionId, proposal.digest);
  assert.equal(await effects.approve(owner, proposal.actionId, proposal.digest), executionId);
  const dispatchId = await effects.commitDispatch(scope, proposal.actionId);
  assert.ok(dispatchId);
  let count = 0;
  let observed = false;
  const publisher = {
    async send() {
      count++;
      throw new Error("Simulated response lost after remote effect");
    },
    async lookup() {
      return observed
        ? { outcome: "applied" as const, evidence: "original execution found" }
        : { outcome: "not_observed" as const, evidence: "provider has not seen the execution yet" };
    },
  };
  assert.equal(await publishOnce(effects, identity, publisher, proposal.actionId, dispatchId), true);
  await reconcilePublication(effects, identity, publisher, proposal.actionId, executionId);
  const [pending] = await pool.execute<RowDataPacket[]>(
    "SELECT state,effect FROM ticket_actions WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)",
    [scope.tenantId, scope.workspaceId, proposal.actionId],
  );
  assert.deepEqual(pending[0], { state: "unknown", effect: "unknown" });
  assert.equal(await publishOnce(effects, identity, publisher, proposal.actionId, dispatchId), false);
  observed = true;
  await reconcilePublication(effects, identity, publisher, proposal.actionId, executionId);
  assert.equal(count, 1);
  const [confirmed] = await pool.execute<RowDataPacket[]>(
    "SELECT state,effect FROM ticket_actions WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)",
    [scope.tenantId, scope.workspaceId, proposal.actionId],
  );
  assert.deepEqual(confirmed[0], { state: "succeeded", effect: "applied" });
});

test("revocation before dispatch and generation changes stop new sends", async () => {
  const original = await preparedPublication();
  const stale = await original.effects.propose(original.owner, original.input);
  await original.effects.approve(original.owner, stale.actionId, stale.digest);
  await original.effects.revoke(original.scope, original.input.permissionId);
  assert.equal(await original.effects.commitDispatch(original.scope, stale.actionId), undefined);

  const current = await preparedPublication();
  const proposal = await current.effects.propose(current.owner, current.input);
  await current.effects.approve(current.owner, proposal.actionId, proposal.digest);
  const dispatch = await current.effects.commitDispatch(current.scope, proposal.actionId);
  assert.ok(dispatch);
  await assert.rejects(
    () => current.effects.consume({ ...current.identity, connectorId: randomUUID() }, proposal.actionId, dispatch),
    { status: 404 },
  );
  current.setGeneration("gen-2");
  assert.equal(await current.effects.consume(current.identity, proposal.actionId, dispatch), undefined);
  assert.equal(await current.effects.commitDispatch(current.scope, proposal.actionId), undefined);
});

test("two schedulers fire the same occurrence once and a later stop fences the committed event", async () => {
  const { scope, connectorId } = await connector();
  const { Schedules } = await import("../../apps/control/src/modules/schedules/store.ts");
  const scheduling = new Schedules(pool, inbound);
  const owner = { ...scope, id: randomUUID() };
  await createRule(pool, scope, { connectorId, eventType: "ledger.due", recipientId: owner.id, target: "ticket", businessField: "month" });
  const delegation = await scheduling.delegate(scope, {
    ownerId: owner.id, sourceId: connectorId, eventType: "ledger.due", maximum: 1,
    expiresAt: new Date(Date.now() + 300_000).toISOString(),
  });
  const spec = { kind: "once" as const, dueAt: new Date(Date.now() - 1000).toISOString(), payload: { month: "2026-11" } };
  const scheduleId = await scheduling.create(owner, delegation, "november", spec);
  assert.equal((await Promise.all([scheduling.triggerOne(scope), scheduling.triggerOne(scope)])).filter(Boolean).length, 1);
  assert.equal(await scheduling.create(owner, delegation, "november", spec), scheduleId);
  assert.equal(await scheduling.triggerOne(scope), false);
  const [occurrences] = await pool.execute<RowDataPacket[]>(
    "SELECT disposition FROM schedule_occurrences WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)",
    [scope.tenantId, scope.workspaceId],
  );
  assert.deepEqual(occurrences, [{ disposition: "accepted" }]);
  await scheduling.stop(owner, scheduleId, "1");
  assert.equal(await runRuleConsumer(inbound, scope, "attention"), true);
  assert.equal(await runRuleConsumer(inbound, scope, "routing"), true);
  const [tickets] = await pool.execute<RowDataPacket[]>(
    "SELECT id FROM tickets WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)",
    [scope.tenantId, scope.workspaceId],
  );
  assert.deepEqual(tickets, []);
});

test("a due daily plan can skip missed work and retain its next named day", async () => {
  const { scope, connectorId } = await connector();
  const { Schedules } = await import("../../apps/control/src/modules/schedules/store.ts");
  const scheduling = new Schedules(pool, inbound);
  const actor = { ...scope, id: randomUUID() };
  const delegationId = await scheduling.delegate(scope, {
    ownerId: actor.id, sourceId: connectorId, eventType: "daily.brief", maximum: 2,
    expiresAt: new Date(Date.now() + 172_800_000).toISOString(),
  });
  const id = await scheduling.create(actor, delegationId, "daily:brief", {
    kind: "daily", zone: "UTC", localTime: "09:00", misfire: "skip", maxLagSeconds: 60, payload: {},
  });
  await pool.execute(
    `UPDATE schedules SET next_due_at=TIMESTAMPADD(DAY,-1,UTC_TIMESTAMP(6))
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
    [scope.tenantId, scope.workspaceId, id],
  );
  assert.equal(await scheduling.triggerOne(scope), true);
  const [occurrences] = await pool.execute<RowDataPacket[]>(
    `SELECT disposition,reason_code,next_due_at AS nextDue FROM schedule_occurrences o JOIN schedules s USING (tenant_id,workspace_id)
     WHERE o.tenant_id=UUID_TO_BIN(?) AND o.workspace_id=UUID_TO_BIN(?) AND s.id=o.schedule_id`,
    [scope.tenantId, scope.workspaceId],
  );
  assert.equal(occurrences[0]?.reason_code, "missed_window");
  assert.equal(occurrences[0]?.disposition, "suppressed");
  assert.match(String(occurrences[0]?.nextDue), /09:00:00/);
});

test("an explicit preference is scoped to the owner and forgetting fences the prior attempt context", async () => {
  const { scope, owner, runtime } = await queuedTicket();
  const { setPreference, forgetPreference } = await import("../../apps/control/src/modules/memory/preferences.ts");
  const first = await runtime.claim(scope, randomUUID());
  assert.ok(first);
  assert.equal(await setPreference(pool, owner, "brief.style", { expectedRevision: "0", value: "concise" }), "1");
  await setPreference(pool, { ...owner, id: randomUUID() }, "brief.style", { expectedRevision: "0", value: "another person's preference" });
  const context = await runtime.readAttemptContext(scope, first);
  assert.deepEqual(context.preferences, [{ key: "brief.style", revision: "1", value: "concise" }]);
  assert.equal(await forgetPreference(pool, owner, "brief.style", "1"), "2");
  await assert.rejects(() => runtime.readAttemptContext(scope, first), { status: 409, code: "context_invalidated" });
  await assert.rejects(() => runtime.submitOutput(scope, first, randomUUID(), { summary: "derived from stale memory" }),
    { status: 409, code: "context_invalidated" });
});

test("poll retries retain the committed receipt across resets and stale generations cannot advance", async () => {
  const { scope, connectorId } = await connector();
  const { PollStore } = await import("../../apps/control/src/modules/ingress/poll-store.ts");
  const poll = new PollStore(pool, inbound);
  await poll.register(scope, connectorId, "primary");
  const grant = await poll.acquire(scope, connectorId, "primary");
  assert.deepEqual(grant.position, { generation: "1", revision: "0", cursor: null });
  const response = { stream: "primary", lease: grant.lease, batchId: randomUUID(), expected: grant.position, nextCursor: null, events: [event] };
  const committed = await poll.acceptBatch(scope, connectorId, response);
  assert.deepEqual(committed.position, { generation: "1", revision: "1", cursor: null });
  assert.equal(committed.eventIds.length, 1);
  assert.deepEqual(await poll.acceptBatch(scope, connectorId, response), committed);
  await assert.rejects(() => poll.acceptBatch(scope, connectorId, { ...response, events: [] }), { code: "poll_batch_conflict" });
  await assert.rejects(() => poll.acceptBatch(scope, connectorId, { ...response, batchId: randomUUID() }), { code: "poll_stale" });
  await poll.reset(scope, connectorId, "primary");
  assert.deepEqual(await poll.acceptBatch(scope, connectorId, response), committed);
  await assert.rejects(() => poll.acceptBatch(scope, connectorId, { ...response, batchId: randomUUID() }), { code: "poll_stale" });
  const newLease = await poll.acquire(scope, connectorId, "primary");
  assert.equal(newLease.position.generation, "2");
  const fresh = await poll.acceptBatch(scope, connectorId, {
    ...response, batchId: randomUUID(), lease: newLease.lease, expected: newLease.position, events: [],
  });
  assert.deepEqual(fresh, { eventIds: [], position: { generation: "2", revision: "1", cursor: null } });
});

test("independent journal rejects altered evidence and reapplies restrictions after a database rewind", async () => {
  const { mkdtemp, rm, writeFile } = await import("node:fs/promises");
  const { tmpdir } = await import("node:os");
  const { join } = await import("node:path");
  const { FileRestrictionJournal } = await import("../../apps/control/src/platform/recovery/journal.ts");
  const { archiveOne, replayRestrictions } = await import("../../apps/control/src/platform/recovery/restrictions.ts");
  const { fileOutboundPolicy } = await import("../../apps/control/src/modules/effects/policy.ts");
  const { setPreference, forgetPreference } = await import("../../apps/control/src/modules/memory/preferences.ts");
  const { scope, connectorId } = await connector();
  const owner = { ...scope, id: randomUUID() };
  await setPreference(pool, owner, "locale", { expectedRevision: "0", value: "old-value", sourceId: connectorId });
  await forgetPreference(pool, owner, "locale", "1");
  await inbound.disconnect(scope, connectorId);
  const root = await mkdtemp(join(tmpdir(), "super-agent-recovery-"));
  try {
    const journal = new FileRestrictionJournal(root);
    assert.equal(await archiveOne(pool, journal, scope), true);
    assert.equal(await archiveOne(pool, journal, scope), true);
    assert.equal(await archiveOne(pool, journal, scope), false);
    const records = await journal.records(scope);
    assert.equal(records.length, 2);
    await assert.rejects(() => journal.preserve({ ...records[0]!, revision: "99" }), /digest conflict/);
    const gatePath = join(root, "gate.json");
    const gate = fileOutboundPolicy(gatePath);
    await assert.rejects(() => gate.generation(scope), { code: "outbound_frozen" });
    await writeFile(gatePath, JSON.stringify({ generation: "restore-2", open: [] }), { mode: 0o600 });
    // Recreate exactly the application rows that the previous recovery point would have held.
    await pool.execute(
      `UPDATE connector_instances SET state='active',revision=1
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
      [scope.tenantId, scope.workspaceId, connectorId],
    );
    await pool.execute(
      `UPDATE user_preferences SET state='active',revision=1,preference_value=JSON_QUOTE('old-value'),source_id=UUID_TO_BIN(?)
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND owner_id=UUID_TO_BIN(?) AND preference_key='locale'`,
      [connectorId, scope.tenantId, scope.workspaceId, owner.id],
    );
    const [deleted] = await pool.execute<RowDataPacket[]>(
      "SELECT protected_at FROM recovery_restrictions WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)",
      [scope.tenantId, scope.workspaceId],
    );
    assert.equal(deleted.filter((row) => row.protected_at).length, 2);
    // Emulate a rewind before the outbox entries while independent evidence is retained.
    await pool.execute(
      "DELETE FROM recovery_restrictions WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)",
      [scope.tenantId, scope.workspaceId],
    );
    assert.equal(await replayRestrictions(pool, journal, scope), 2);
    assert.equal(await replayRestrictions(pool, journal, scope), 2);
    await assert.rejects(() => inbound.accept(scope, connectorId, event), { status: 403 });
    const [restored] = await pool.execute<RowDataPacket[]>(
      `SELECT state,revision,preference_value FROM user_preferences
       WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND owner_id=UUID_TO_BIN(?)`,
      [scope.tenantId, scope.workspaceId, owner.id],
    );
    assert.deepEqual(restored[0], { state: "forgotten", revision: "2", preference_value: null });
    await assert.rejects(() => gate.generation(scope), { code: "outbound_frozen" });
  } finally {
    await rm(root, { recursive: true });
  }
});

test("a critical grant can deliver a minimal notice with no ticket, router or model", async () => {
  const { scope, connectorId } = await connector();
  const recipientId = randomUUID();
  const ruleId = await createRule(pool, scope, { connectorId, eventType: event.type, recipientId, target: "critical_inbox" });
  const provider = randomUUID();
  await inbound.register(scope, provider, "Simulated notification delivery");
  const { EffectStore } = await import("../../apps/control/src/modules/effects/store.ts");
  const { createNoticeGrant, NoticeStore } = await import("../../apps/control/src/modules/attention/notices.ts");
  const { publishOnce } = await import("../../apps/connector-host/src/publish.ts");
  const policy = { async generation() { return "test-notice-generation"; } };
  const permissionId = await new EffectStore(pool, policy).allow(scope, {
    connectorId: provider, capability: "notice.deliver", version: 1, target: "test-oncall",
  });
  await createNoticeGrant(pool, scope, {
    ruleId, permissionId, remaining: 1, expiresAt: new Date(Date.now() + 60_000).toISOString(),
  });
  await inbound.accept(scope, connectorId, { ...event, payload: { private: "must not leave the work space" } });
  assert.equal(await runRuleConsumer(inbound, scope, "attention"), true);
  const [rows] = await pool.execute<RowDataPacket[]>(
    "SELECT BIN_TO_UUID(id) AS id FROM notice_deliveries WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)",
    [scope.tenantId, scope.workspaceId],
  );
  assert.equal(rows.length, 1);
  const noticeId = String(rows[0]?.id);
  const notices = new NoticeStore(pool, policy);
  const permit = await notices.commitDispatch(scope, noticeId);
  assert.ok(permit);
  const delivered: import("../../packages/connector-sdk/src/events.ts").Json[] = [];
  const simulated = {
    async send(input: import("../../packages/internal-protocol/src/effects.ts").Publication) {
      delivered.push(input.document);
      return { evidence: "Simulator accepted the notice" };
    },
    async lookup() { return { outcome: "not_observed" as const, evidence: "No receipt" }; },
  };
  assert.equal(await publishOnce(notices, { ...scope, connectorId: provider }, simulated, noticeId, permit), true);
  assert.equal(await publishOnce(notices, { ...scope, connectorId: provider }, simulated, noticeId, permit), false);
  assert.deepEqual(delivered, [{ template: "critical-event", eventType: "monitor.alert" }]);
  const [tickets] = await pool.execute<RowDataPacket[]>(
    "SELECT id FROM tickets WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)",
    [scope.tenantId, scope.workspaceId],
  );
  assert.deepEqual(tickets, []);
});

test("concurrent evidence shares one signal per occurrence and only higher allowed levels allocate another notice", async () => {
  const { scope, connectorId } = await connector();
  const recipientId = randomUUID();
  const ruleId = await createRule(pool, scope, {
    connectorId, eventType: event.type, recipientId, target: "critical_inbox",
    signal: { occurrenceField: "occurrence", severityField: "level", deliveryLevels: [1, 2, 3] },
  });
  const provider = randomUUID();
  await inbound.register(scope, provider, "Signal notifications");
  const { EffectStore } = await import("../../apps/control/src/modules/effects/store.ts");
  const { createNoticeGrant, NoticeStore } = await import("../../apps/control/src/modules/attention/notices.ts");
  const policy = { async generation() { return "test-signal"; } };
  const permissions = new EffectStore(pool, policy);
  const permissionId = await permissions.allow(scope, { connectorId: provider, capability: "notice.deliver", version: 1, target: "oncall" });
  await createNoticeGrant(pool, scope, { ruleId, permissionId, remaining: 5, expiresAt: new Date(Date.now() + 60_000).toISOString() });
  const accept = (id: string, level: number, occurrence?: string) => inbound.accept(scope, connectorId, {
    ...event, externalId: id, payload: { level, ...(occurrence ? { occurrence } : {}) },
  });
  const start = await mysqlUtcNow();
  await Promise.all([accept("same-a", 1, "incident-1"), accept("same-b", 1, "incident-1")]);
  await Promise.all([runRuleConsumer(inbound, scope, "attention"), runRuleConsumer(inbound, scope, "attention")]);
  while (await runRuleConsumer(inbound, scope, "attention")) { /* complete any row bypassed by a concurrent lease */ }
  const deliveries = async () => (await pool.execute<RowDataPacket[]>(
    `SELECT BIN_TO_UUID(id) AS id,body FROM notice_deliveries WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)`,
    [scope.tenantId, scope.workspaceId],
  ))[0];
  const initial = await deliveries();
  assert.equal(initial.length, 1);
  const notices = new NoticeStore(pool, policy);
  const permit = await notices.commitDispatch(scope, initial[0]!.id);
  assert(permit);
  const send = await notices.consume({ ...scope, connectorId: provider }, initial[0]!.id, permit);
  assert(send);
  await notices.record({ ...scope, connectorId: provider }, initial[0]!.id, send.executionId, {
    id: randomUUID(), outcome: "unknown", evidence: "No acknowledgement",
  });
  for (const [key, level, occurrence] of [
    ["upgrade", 2, "incident-1"], ["repeat", 2, "incident-1"], ["late-low", 1, "incident-1"],
    ["unverified", 3, undefined], ["new-incident", 1, "incident-2"],
  ] as const) {
    await accept(key, level, occurrence);
    assert(await runRuleConsumer(inbound, scope, "attention"));
  }
  const rows = await deliveries();
  assert.equal(rows.length, 3);
  const signalKey = initial[0]!.body.signal.occurrenceId;
  assert.deepEqual(rows.filter(({ body }) => body.signal.occurrenceId === signalKey).map(({ body }) => body.signal.severity).sort(), [1, 2]);
  const inbox = await readInbox(pool, { ...scope, id: recipientId });
  assert.equal(inbox.length, 3);
  const first = inbox.find((item) => item.occurrenceId === signalKey);
  assert.equal(Number(first?.severity), 2);
  assert.equal(Number(first?.observations), 5);
  const escalation = rows.find(({ body }) => body.signal.occurrenceId === signalKey && body.signal.severity === 2);
  assert(escalation);
  const permit2 = await notices.commitDispatch(scope, escalation.id);
  assert(permit2);
  assert(await notices.consume({ ...scope, connectorId: provider }, escalation.id, permit2));
  const end = await mysqlUtcNow();
  const { Briefs } = await import("../../apps/control/src/modules/attention/briefs.ts");
  const briefs = new Briefs(pool);
  const viewer = { ...scope, id: recipientId };
  const briefId = await briefs.freeze(viewer, { policy: "grouped", windowNo: "1", start, end, zone: "UTC" });
  const brief = await briefs.read(viewer, briefId);
  assert.equal(brief.items.length, 3);
  assert.equal(brief.items.filter((item) => item.disposition === "delivery_unconfirmed").length, 1);
});

test("a reconnecting SSE reader continues from its cursor and closes when the source is revoked", async () => {
  const { scope, connectorId } = await connector();
  const owner = { ...scope, id: randomUUID(), kind: "user" as const };
  const key = randomUUID();
  await createRule(pool, scope, { connectorId, eventType: event.type, recipientId: owner.id, target: "ticket", businessField: "source" });
  await inbound.accept(scope, connectorId, event);
  assert(await runRuleConsumer(inbound, scope, "routing"));
  const runtime = new TicketRuntime(pool);
  const lease = await runtime.claim(scope, randomUUID());
  assert(lease);
  const { ticketEvents, ticketView } = await import("../../apps/control/src/modules/execution/timeline.ts");
  const server = controlServer({
    ingress: inbound,
    tickets: { control: (actor, command) => runtime.control(actor, command),
      read: (actor, id) => ticketView(pool, actor, id), timeline: (actor, id, after) => ticketEvents(pool, actor, id, after) },
    identify: localIdentity([{ ...owner, sha256: createHash("sha256").update(key).digest("hex") }]),
    async ready() { await pool.query("SELECT 1"); },
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const address = server.address();
    assert(address && typeof address === "object");
    const url = `http://127.0.0.1:${address.port}/v1/tickets/${lease.ticketId}/events`;
    const headers = { authorization: `Bearer ${key}` };
    const earlier = await fetch(url, { headers, signal: AbortSignal.timeout(3000) });
    assert.equal(earlier.status, 200);
    const { items } = await earlier.json() as { items: { cursor: string; kind: string }[] };
    const cursor = items.at(-1)?.cursor;
    assert(cursor);
    await runtime.yieldForReply(scope, lease, { id: randomUUID(), prompt: "Specify the batch", deadlineAt: new Date(Date.now() + 45_000).toISOString(), checkpoint: null });
    const reconnected = await fetch(url, { headers: { ...headers, accept: "text/event-stream", "last-event-id": cursor }, signal: AbortSignal.timeout(3000) });
    assert.equal(reconnected.status, 200);
    const reader = reconnected.body?.getReader();
    assert(reader);
    const first = await reader.read();
    assert.match(Buffer.from(first.value ?? []).toString(), /turn\.waiting/);
    assert.doesNotMatch(Buffer.from(first.value ?? []).toString(), /turn\.claimed/);
    await inbound.disconnect(scope, connectorId);
    assert((await reader.read()).done);
    assert.equal((await fetch(url, { headers, signal: AbortSignal.timeout(3000) })).status, 404);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
});

test("a paused turn can durably receive an answer without waking until the owner resumes", async () => {
  const { scope, owner, runtime } = await queuedTicket();
  const { ticketEvents, ticketView } = await import("../../apps/control/src/modules/execution/timeline.ts");
  const first = await runtime.claim(scope, randomUUID());
  assert.ok(first);
  const request = {
    id: randomUUID(), prompt: "Select a period", checkpoint: null,
    deadlineAt: new Date(Date.now() + 60_000).toISOString(),
  };
  await runtime.yieldForReply(scope, first, request);
  const mutation = {
    ticketId: first.ticketId, turnId: first.turnId, expectedRevision: "1", commandId: randomUUID(), action: "pause" as const,
  };
  assert.equal(await runtime.control(owner, mutation), "2");
  assert.equal(await runtime.control(owner, mutation), "2");
  await runtime.answer(owner, request.id, randomUUID(), "1", "November");
  assert.equal((await ticketView(pool, owner, first.ticketId)).turns[0]?.state, "paused");
  assert.equal(await runtime.claim(scope, randomUUID()), undefined);
  assert.equal(await runtime.control(owner, {
    ticketId: first.ticketId, turnId: first.turnId, expectedRevision: "2", commandId: randomUUID(), action: "resume",
  }), "3");
  assert.equal((await runtime.claim(scope, randomUUID()))?.turnId, first.turnId);
  const events = await ticketEvents(pool, owner, first.ticketId, "0");
  assert(events.some((event) => event.kind === "wait.answered"));
  const lastCursor = events.at(-1)?.cursor.split(":")[1];
  assert.ok(lastCursor);
  assert.deepEqual(await ticketEvents(pool, owner, first.ticketId, lastCursor), []);
  await assert.rejects(() => ticketView(pool, { ...owner, id: randomUUID() }, first.ticketId), { status: 404 });
  assert.equal(await runtime.control(owner, {
    ticketId: first.ticketId, expectedRevision: "3", commandId: randomUUID(), action: "stop_ticket",
  }), "4");
  assert.equal((await ticketView(pool, owner, first.ticketId)).state, "closed");
  assert.equal(await runtime.claim(scope, randomUUID()), undefined);
});

test("a frozen brief omits already announced items and distinguishes unproven source coverage", async () => {
  const { scope, connectorId } = await connector();
  const gap = randomUUID();
  const recipient = { ...scope, id: randomUUID() };
  const ruleId = await createRule(pool, scope, {
    connectorId, eventType: event.type, recipientId: recipient.id, target: "critical_inbox",
  });
  await inbound.register(scope, gap, "Source with no completed coverage evidence");
  await createRule(pool, scope, { connectorId: gap, eventType: event.type, recipientId: recipient.id, target: "critical_inbox" });
  const { Briefs } = await import("../../apps/control/src/modules/attention/briefs.ts");
  const { EffectStore } = await import("../../apps/control/src/modules/effects/store.ts");
  const { NoticeStore, createNoticeGrant } = await import("../../apps/control/src/modules/attention/notices.ts");
  const policy = { async generation() { return "brief-test"; } };
  const channel = randomUUID();
  await inbound.register(scope, channel, "Simulated channel");
  const permissionId = await new EffectStore(pool, policy).allow(scope, {
    connectorId: channel, capability: "notice.deliver", version: 1, target: "oncall",
  });
  await createNoticeGrant(pool, scope, { ruleId, permissionId, remaining: 1, expiresAt: new Date(Date.now() + 60_000).toISOString() });
  const start = await mysqlUtcNow();
  await inbound.accept(scope, connectorId, event);
  await runRuleConsumer(inbound, scope, "attention");
  const notices = new NoticeStore(pool, policy);
  const [noticesBefore] = await pool.execute<RowDataPacket[]>(
    "SELECT BIN_TO_UUID(id) AS id, BIN_TO_UUID(execution_id) AS executionId FROM notice_deliveries WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)",
    [scope.tenantId, scope.workspaceId],
  );
  const noticeId = String(noticesBefore[0]?.id);
  const dispatch = await notices.commitDispatch(scope, noticeId);
  assert.ok(dispatch);
  const receiver = { ...scope, connectorId: channel };
  assert.ok(await notices.consume(receiver, noticeId, dispatch));
  await notices.record(receiver, noticeId, String(noticesBefore[0]?.executionId), {
    id: randomUUID(), outcome: "applied", evidence: "Simulated channel confirmed",
  });
  await inbound.accept(scope, connectorId, { ...event, externalId: "second" });
  await runRuleConsumer(inbound, scope, "attention");
  const end = await mysqlUtcNow();
  const briefs = new Briefs(pool);
  await briefs.recordCoverage({ ...scope, connectorId }, { checkId: randomUUID(), start, end, status: "complete" });
  const window = { policy: "daily", windowNo: "1", start, end, zone: "UTC" };
  const id = await briefs.freeze(recipient, window);
  assert.equal(await briefs.freeze(recipient, window), id);
  await assert.rejects(() => briefs.freeze(recipient, { ...window, zone: "America/New_York" }), { status: 409 });
  const brief = await briefs.read(recipient, id);
  assert.equal(brief.items.length, 1);
  assert.equal(brief.items[0]?.disposition, "new_attention");
  assert.equal(brief.coverage.find((source) => source.connectorId === connectorId)?.disposition, "covered");
  assert.equal(brief.coverage.find((source) => source.connectorId === gap)?.disposition, "coverage_unproven");
  await inbound.disconnect(scope, connectorId);
  assert.equal((await briefs.read(recipient, id)).items.length, 0);
});

test("the output API attaches a large artifact atomically and revokes download with its preference dependency", async () => {
  const { mkdtemp, rm } = await import("node:fs/promises");
  const { tmpdir } = await import("node:os");
  const { join } = await import("node:path");
  const { LocalArtifacts, sha256 } = await import("../../apps/control/src/platform/artifacts/objects.ts");
  const { ArtifactStore } = await import("../../apps/control/src/platform/artifacts/store.ts");
  const { setPreference, forgetPreference } = await import("../../apps/control/src/modules/memory/preferences.ts");
  const { ticketView } = await import("../../apps/control/src/modules/execution/timeline.ts");
  const root = await mkdtemp(join(tmpdir(), "super-agent-output-"));
  const { scope, connectorId } = await connector();
  const owner = { ...scope, id: randomUUID(), kind: "user" as const };
  const worker = { ...scope, id: randomUUID(), kind: "worker" as const };
  const outsider = { ...scope, id: randomUUID(), kind: "user" as const };
  const credentials = [worker, owner, outsider].map((principal) => ({ principal, token: randomUUID() }));
  await setPreference(pool, owner, "artifact.format", { expectedRevision: "0", value: "binary" });
  await createRule(pool, scope, { connectorId, eventType: event.type, recipientId: owner.id, target: "ticket", businessField: "source" });
  await inbound.accept(scope, connectorId, event);
  await runRuleConsumer(inbound, scope, "routing");
  const runtime = new TicketRuntime(pool, new ArtifactStore(pool, new LocalArtifacts(root)));
  const lease = await runtime.claim(scope, worker.id);
  assert(lease);
  await runtime.readAttemptContext(scope, lease);
  const { workerId: _workerId, ...attempt } = lease;
  const server = controlServer({
    ingress: inbound, runtime,
    identify: localIdentity(credentials.map(({ principal, token }) => ({
      ...principal, sha256: createHash("sha256").update(token).digest("hex"),
    }))),
    async ready() { await pool.query("SELECT 1"); },
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const address = server.address();
    assert(address && typeof address === "object");
    const call = (path: string, identity: number, body?: unknown) => fetch(`http://127.0.0.1:${address.port}${path}`, {
      method: body === undefined ? "GET" : "POST",
      headers: { authorization: `Bearer ${credentials[identity]!.token}`, "content-type": "application/json" },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    const content = Buffer.alloc(512 * 1024, 0x9a);
    const artifactId = randomUUID();
    const outputId = randomUUID();
    const upload = { attempt, artifactId, base64: content.toString("base64") };
    const output = { attempt, outputId, document: { name: "audit" }, artifactIds: [artifactId] };
    assert.equal((await call("/internal/v1/turns/output", 0, output)).status, 404);
    const uploaded = await call("/internal/v1/turns/artifacts", 0, upload);
    assert.equal(uploaded.status, 202);
    assert.equal((await uploaded.json()).sha256, sha256(content).toString("hex"));
    assert.equal((await call("/internal/v1/turns/artifacts", 0, upload)).status, 202);
    assert.equal((await call("/internal/v1/turns/artifacts", 0, { ...upload, base64: "YQ==" })).status, 409);
    assert.equal((await call("/internal/v1/turns/output", 0, output)).status, 202);
    assert.equal((await call("/internal/v1/turns/output", 0, output)).status, 202);
    assert.equal((await call("/internal/v1/turns/output", 0, { ...output, artifactIds: [] })).status, 409);
    const path = `/v1/outputs/${outputId}/artifacts/${artifactId}`;
    assert.equal((await call(path, 2)).status, 404);
    const download = await call(path, 1);
    assert.equal(download.status, 200);
    assert.deepEqual(Buffer.from(await download.arrayBuffer()), content);
    assert.equal((await ticketView(pool, owner, lease.ticketId)).outputs[0]?.artifacts?.[0]?.id, artifactId);
    await forgetPreference(pool, owner, "artifact.format", "1");
    assert.equal((await call(path, 1)).status, 409);
    assert.deepEqual((await ticketView(pool, owner, lease.ticketId)).outputs, []);
  } finally {
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(root, { force: true, recursive: true });
  }
});

test("artifact retention serializes references and cleanup and isolates late writes", async () => {
  const { mkdtemp, rm } = await import("node:fs/promises");
  const { tmpdir } = await import("node:os");
  const { join } = await import("node:path");
  const { transaction } = await import("../../apps/control/src/platform/mysql.ts");
  const { LocalArtifacts, sha256 } = await import("../../apps/control/src/platform/artifacts/objects.ts");
  const { ArtifactStore } = await import("../../apps/control/src/platform/artifacts/store.ts");
  const root = await mkdtemp(join(tmpdir(), "super-agent-artifacts-"));
  const scope = { tenantId: randomUUID(), workspaceId: randomUUID() };
  const content = Buffer.from("Immutable reconciliation artifact");
  const digest = sha256(content);
  const metadata = { bytes: content.byteLength, sha256: digest.toString("hex"), uploadMs: 60_000 };
  const files = new LocalArtifacts(root);
  const artifacts = new ArtifactStore(pool, files);
  const expire = (id: string) => pool.execute(
    `UPDATE artifacts SET expires_at=TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(6))
     WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND id=UUID_TO_BIN(?)`,
    [scope.tenantId, scope.workspaceId, id],
  );
  try {
    const reference = randomUUID();
    const pinned = await artifacts.reserve(scope, metadata);
    await assert.rejects(() => artifacts.store(scope, pinned, Buffer.from("wrong")), { code: "artifact_mismatch" });
    await artifacts.store(scope, pinned, content);
    assert.equal(await artifacts.collectOne(scope), false);
    await transaction(pool, (db) => artifacts.attach(db, scope, pinned, reference));
    await expire(pinned);
    assert.equal(await artifacts.collectOne(scope), false);
    assert.deepEqual(await artifacts.readVerified(scope, pinned), content);
    const staged = await artifacts.reserve(scope, metadata);
    await artifacts.store(scope, staged, content);
    await expire(staged);
    const result = await Promise.allSettled([
      artifacts.collectOne(scope),
      transaction(pool, (db) => artifacts.attach(db, scope, staged, randomUUID())),
    ]);
    const cleanup = result[0];
    assert(cleanup?.status === "fulfilled");
    assert.equal(result[1]?.status, "rejected");
    if (!cleanup.value) assert.equal(await artifacts.collectOne(scope), true);
    await assert.rejects(() => files.get(scope, staged), { code: "ENOENT" });
    await files.put(scope, staged, content, digest);
    assert.equal(await artifacts.removeLateVersion(scope, staged), true);
    await assert.rejects(() => files.get(scope, staged), { code: "ENOENT" });
    await assert.rejects(() => artifacts.readVerified({ ...scope, workspaceId: randomUUID() }, pinned), { status: 404 });
  } finally {
    await rm(root, { recursive: true });
  }
});

test("a verified provider idempotency contract allows one protected retry on the same execution key", async () => {
  const { generateKeyPairSync, sign } = await import("node:crypto");
  const { proofMessage } = await import("../../apps/control/src/modules/effects/retry-proof.ts");
  const { publishOnce } = await import("../../apps/connector-host/src/publish.ts");
  const { effects, owner, identity, input, scope } = await preparedPublication();
  const action = await effects.propose(owner, input);
  const executionId = await effects.approve(owner, action.actionId, action.digest);
  const original = await effects.commitDispatch(scope, action.actionId);
  assert.ok(original);
  const actualKeys = new Set<string>();
  let calls = 0;
  const publisher = {
    async send(publication: import("../../packages/internal-protocol/src/effects.ts").Publication) {
      actualKeys.add(publication.executionId);
      calls++;
      throw new Error("Fixture lost the original response");
    },
    async sendProtected(publication: import("../../packages/internal-protocol/src/effects.ts").Publication) {
      assert.equal(publication.executionId, executionId);
      assert.equal(publication.retry?.kind, "provider_idempotency");
      actualKeys.add(publication.executionId);
      calls++;
      return { evidence: "Fixture deduplicated the original and retry" };
    },
    async lookup() { return { outcome: "not_observed" as const, evidence: "Fixture query not authoritative" }; },
  };
  await publishOnce(effects, identity, publisher, action.actionId, original);
  const { privateKey, publicKey } = generateKeyPairSync("ed25519");
  const now = Date.now();
  const proof = {
    ...scope, connectorId: identity.connectorId, executionId, priorPermitId: original,
    capability: "artifact.publish", version: 1, approvalDigest: action.digest,
    issuedAt: new Date(now - 500).toISOString(),
    proofExpiresAt: new Date(now + 30_000).toISOString(),
    kind: "provider_idempotency", remoteKey: executionId, coverageStart: new Date(now - 1000).toISOString(),
    coverageEnd: new Date(now + 60_000).toISOString(), oldAdmissionEnds: new Date(now + 30_000).toISOString(),
    newAdmissionEnds: new Date(now + 30_000).toISOString(), providerEnforcesAdmissionExpiry: true,
  } as const;
  const authority = { connectorId: identity.connectorId, key: publicKey };
  const signature = sign(null, proofMessage(proof), privateKey);
  await assert.rejects(() => effects.commitVerifiedRetry(scope, action.actionId, authority, { ...proof, oldAdmissionEnds: new Date(now + 90_000).toISOString() }, signature),
    { code: "retry_evidence" });
  const retry = await effects.commitVerifiedRetry(scope, action.actionId, authority, proof, signature);
  assert.notEqual(retry, original);
  assert.equal(await publishOnce(effects, identity, publisher, action.actionId, retry), true);
  assert.equal(await publishOnce(effects, identity, publisher, action.actionId, retry), false);
  assert.equal(calls, 2);
  assert.equal(actualKeys.size, 1);
});
