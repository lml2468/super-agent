import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import type { RowDataPacket } from "mysql2/promise";
import { migrate } from "../../apps/control/src/migrate.ts";
import { IngressStore } from "../../apps/control/src/modules/ingress/store.ts";
import { createRule } from "../../apps/control/src/modules/routing/rules.ts";
import { Schedules } from "../../apps/control/src/modules/schedules/store.ts";
import { EffectStore } from "../../apps/control/src/modules/effects/store.ts";
import { fileOutboundPolicy } from "../../apps/control/src/modules/effects/policy.ts";
import { mysqlPool } from "../../apps/control/src/platform/mysql.ts";
import { FileEffectEvidence } from "../../apps/connector-host/src/evidence.ts";

function command(file: string, extra: Record<string, string>, args: string[] = []) {
  const child = spawn(process.execPath, [file, ...args], { env: { ...process.env, ...extra }, stdio: ["ignore", "pipe", "pipe"] });
  let output = "";
  let errors = "";
  let closed = false;
  child.stdout.on("data", (chunk: Buffer) => { output += chunk.toString("utf8"); });
  child.stderr.on("data", (chunk: Buffer) => { errors += chunk.toString("utf8"); });
  const done = new Promise<{ code: number | null; output: string; errors: string }>((resolve) => {
    child.once("close", (code) => { closed = true; resolve({ code, output, errors }); });
  });
  return {
    done,
    async port() {
      for (let i = 0; i < 100; i++) {
        const match = /is listening on (\d+)/.exec(output);
        if (match?.[1]) return Number(match[1]);
        if (closed) throw new Error(`Child failed to start: ${errors}`);
        await sleep(50);
      }
      throw new Error("Child startup timed out");
    },
    async stop() {
      if (!closed) child.kill("SIGTERM");
      await done;
    },
  };
}

async function waitFor<T>(read: () => Promise<T | undefined>): Promise<T> {
  for (let retry = 0; retry < 100; retry++) {
    const result = await read();
    if (result !== undefined) return result;
    await sleep(60);
  }
  throw new Error("Acceptance poll timed out");
}

test("scheduled ticket survives separate control and DSH restarts, exact approval, and a lost external receipt", { timeout: 55_000 }, async () => {
  const url = process.env.SUPER_AGENT_TEST_DATABASE_URL;
  if (!url) throw new Error("SUPER_AGENT_TEST_DATABASE_URL is required");
  const pool = mysqlPool(url);
  const root = await mkdtemp(join(tmpdir(), "super-agent-acceptance-"));
  const processes: Array<ReturnType<typeof command>> = [];
  try {
    const scope = { tenantId: randomUUID(), workspaceId: randomUUID() };
    const id = randomUUID();
    const owner = { ...scope, id };
    const workerId = randomUUID();
    const timerId = randomUUID();
    const providerId = randomUUID();
    const userToken = randomUUID();
    const workerToken = randomUUID();
    const executorToken = randomUUID();
    const srcToken = randomUUID();
    const hash = (value: string) => createHash("sha256").update(value).digest("hex");
    const principals = [
      { ...scope, id, kind: "user", sha256: hash(userToken) },
      { ...scope, id: workerId, kind: "worker", sha256: hash(workerToken) },
      { ...scope, id: randomUUID(), connectorId: providerId, kind: "executor", sha256: hash(executorToken) },
      { ...scope, id: randomUUID(), connectorId: timerId, kind: "connector", sha256: hash(srcToken) },
    ];
    const inbound = new IngressStore(pool);
    const gate = join(root, "gate.json");
    await writeFile(gate, JSON.stringify({ generation: "acceptance", open: [{ ...scope, direction: "dispatch" }] }), { mode: 0o600 });

    function server(consumerScopes = [scope]) {
      const process = command("apps/control/src/main.ts", {
        PORT: "0", SUPER_AGENT_DATABASE_URL: url!,
        SUPER_AGENT_ENABLE_LOCAL_AUTH: "1", SUPER_AGENT_LOCAL_PRINCIPALS: JSON.stringify(principals),
        SUPER_AGENT_CONSUMER_SCOPES: JSON.stringify(consumerScopes),
        SUPER_AGENT_OUTBOUND_POLICY_PATH: gate, SUPER_AGENT_RECOVERY_JOURNAL_DIR: join(root, "journal"),
      });
      processes.push(process);
      return process;
    }
    const [tables] = await pool.query<RowDataPacket[]>(
      "SELECT 1 FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='schema_migrations'",
    );
    if (tables.length === 0) {
      const probe = server([]);
      const uninitialized = await fetch(`http://127.0.0.1:${await probe.port()}/health`, { signal: AbortSignal.timeout(5000) });
      assert.equal(uninitialized.status, 503);
      assert.equal((await uninitialized.json()).code, "schema_not_initialized");
      await probe.stop();
    }
    await migrate(url);
    await inbound.register(scope, timerId, "Simulated schedule source");
    await inbound.register(scope, providerId, "Simulated output provider");
    await createRule(pool, scope, { connectorId: timerId, eventType: "ledger.due", target: "ticket", businessField: "month", recipientId: id });
    const delegationId = await new Schedules(pool, inbound).delegate(scope, {
      ownerId: id, sourceId: timerId, eventType: "ledger.due", maximum: 1,
      expiresAt: new Date(Date.now() + 120_000).toISOString(),
    });
    const permissionId = await new EffectStore(pool, fileOutboundPolicy(gate)).allow(scope, {
      connectorId: providerId, capability: "artifact.publish", version: 1, target: "safe-test-report",
    });
    let control = server();
    let origin = `http://127.0.0.1:${await control.port()}`;
    const health = await fetch(`${origin}/health`, { signal: AbortSignal.timeout(5000) });
    assert.equal(health.status, 200);
    assert.deepEqual(await health.json(), { status: "ready" });
    const any = <T>(value: unknown) => value as T;
    async function send(path: string, token: string, body?: unknown) {
      const response = await fetch(origin + path, {
        method: body === undefined ? "GET" : "POST",
        headers: { authorization: "Bearer " + token, "content-type": "application/json" },
        ...(body == null ? {} : { body: JSON.stringify(body) }),
        signal: AbortSignal.timeout(5000),
      });
      return { status: response.status, body: await response.json() };
    }
    const planned = await send("/v1/schedules", userToken, {
      delegationId, slot: "november-2026",
      spec: { kind: "once", dueAt: new Date(Date.now() - 1000).toISOString(), payload: { month: "2026-11" } },
    });
    assert.equal(planned.status, 202, JSON.stringify(planned.body));
    const ticketId = await waitFor(async () => {
      const [rows] = await pool.execute<Array<RowDataPacket & { id: string }>>(
        "SELECT BIN_TO_UUID(id) AS id FROM tickets WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?)",
        [scope.tenantId, scope.workspaceId],
      );
      return rows[0]?.id;
    });
    const initial = command("tests/fixtures/worker-process.ts", { SUPER_AGENT_TEST_ORIGIN: origin, SUPER_AGENT_TEST_TOKEN: workerToken }, ["wait"]);
    processes.push(initial);
    const result = await initial.done;
    assert.equal(result.code, 0, result.errors);
    assert.match(result.output, /"waiting"/);

    await control.stop();
    control = server();
    origin = `http://127.0.0.1:${await control.port()}`;
    const waiting = await send(`/v1/tickets/${ticketId}`, userToken);
    const status = any<{ waits: Array<{ id: string; revision: string }> }>(waiting.body);
    const request = status.waits[0];
    assert.ok(request);
    const reply = await send(`/v1/response-requests/${request.id}/reply`, userToken, {
      commandId: randomUUID(), expectedRevision: request.revision, answer: "Account A",
    });
    assert.equal(reply.status, 202);
    const continued = command("tests/fixtures/worker-process.ts", { SUPER_AGENT_TEST_ORIGIN: origin, SUPER_AGENT_TEST_TOKEN: workerToken }, ["resume"]);
    processes.push(continued);
    const settled = await continued.done;
    assert.equal(settled.code, 0, settled.errors);
    assert.match(settled.output, /"output"/);
    const draft = any<{ outputs: Array<{ id: string; digest: string }> }>(
      (await send(`/v1/tickets/${ticketId}`, userToken)).body,
    ).outputs[0];
    assert.ok(draft);
    const viewed = await send(`/v1/outputs/${draft.id}`, userToken);
    assert.equal(viewed.status, 200);
    assert.deepEqual(viewed.body.document, { month: "2026-11", account: "A", variance: 0 });
    assert.equal(viewed.body.digest, draft.digest);
    assert.equal((await send(`/v1/outputs/${draft.id}/verification`, userToken, {
      verificationId: randomUUID(), digest: draft.digest, verdict: "accepted", evidence: "Test account and totals verified",
    })).status, 202);
    const proposal = await send("/v1/actions", userToken, {
      outputId: draft.id, permissionId, slot: "published-report", expiresAt: new Date(Date.now() + 60_000).toISOString(),
    });
    assert.equal(proposal.status, 202, JSON.stringify(proposal.body));
    const { actionId, digest } = any<{ actionId: string; digest: string }>(proposal.body);
    const approval = await send(`/v1/actions/${actionId}/approve`, userToken, { digest });
    assert.equal(approval.status, 202);
    const { executionId } = any<{ executionId: string }>(approval.body);
    const permitId = await waitFor(async () => {
      const [rows] = await pool.execute<Array<RowDataPacket & { id: string }>>(
        "SELECT BIN_TO_UUID(id) AS id FROM action_dispatches WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND action_id=UUID_TO_BIN(?)",
        [scope.tenantId, scope.workspaceId, actionId],
      );
      return rows[0]?.id;
    });
    assert.equal((await send(`/internal/v1/effects/ticket/${actionId}/consume`, srcToken, { permitId })).status, 403);
    assert.equal((await send("/internal/v1/effects/ticket/next", srcToken, {})).status, 403);

    const mock = command("tests/fixtures/mock-provider.ts", {});
    processes.push(mock);
    const provider = `http://127.0.0.1:${await mock.port()}`;
    const executorCredential = join(root, "executor.token");
    const externalEvidence = join(root, "effect-evidence");
    await writeFile(executorCredential, executorToken, { mode: 0o600 });
    async function execute() {
      const process = command("apps/connector-host/src/main.ts", {
        SUPER_AGENT_CONTROL_URL: origin, SUPER_AGENT_TEST_PROVIDER: provider, SUPER_AGENT_CONTROL_TOKEN_FILE: executorCredential,
        SUPER_AGENT_EXECUTOR_SCOPE: JSON.stringify({ ...scope, connectorId: providerId }),
        SUPER_AGENT_PUBLISHER_PATH: resolve("tests/fixtures/mock-publisher.ts"),
        SUPER_AGENT_EFFECT_EVIDENCE_DIR: externalEvidence,
      }, ["--once"]);
      processes.push(process);
      const result = await process.done;
      assert.equal(result.code, 0, result.errors);
      return result.output;
    }
    assert.match(await execute(), /"kind":"ticket","result":"processed"/);
    const independent = await new FileEffectEvidence(externalEvidence).records({ ...scope, connectorId: providerId });
    assert.equal(independent[0]?.executionId, executionId);
    assert.equal(independent[0]?.actionId, actionId);
    assert.match(JSON.stringify((await send(`/v1/actions/${actionId}`, userToken)).body), /"effect":"unknown"/);
    assert.deepEqual((await send(`/internal/v1/effects/ticket/${actionId}/consume`, executorToken, { permitId })).body, { publication: null });
    assert.match(await execute(), /"kind":"ticket","result":"looked_up"/);
    assert.match(await execute(), /"kind":"ticket","result":"idle"/);
    const completed = (await send(`/v1/actions/${actionId}`, userToken)).body;
    assert.equal(completed.executionId, executionId);
    assert.equal(completed.effect, "applied");
    assert.deepEqual(await (await fetch(provider + "/counts")).json(), [1]);
  } finally {
    await Promise.all(processes.reverse().map((process) => process.stop()));
    await pool.end();
    await rm(root, { recursive: true });
  }
});
