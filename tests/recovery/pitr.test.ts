import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { promisify } from "node:util";
import type { RowDataPacket } from "mysql2/promise";
import { migrate } from "../../apps/control/src/migrate.ts";
import { fileOutboundPolicy } from "../../apps/control/src/modules/effects/policy.ts";
import { IngressStore } from "../../apps/control/src/modules/ingress/store.ts";
import { forgetPreference, setPreference } from "../../apps/control/src/modules/memory/preferences.ts";
import { mysqlPool } from "../../apps/control/src/platform/mysql.ts";
import { FileRestrictionJournal } from "../../apps/control/src/platform/recovery/journal.ts";
import { archiveOne } from "../../apps/control/src/platform/recovery/restrictions.ts";
import { fileRecoveryAccess } from "../../apps/control/src/platform/recovery/access.ts";
import { controlServer } from "../../apps/control/src/http/server.ts";
import { createRule, readInbox, runRuleConsumer } from "../../apps/control/src/modules/routing/rules.ts";
import { TicketRuntime } from "../../apps/control/src/modules/execution/runtime.ts";
import { EffectStore } from "../../apps/control/src/modules/effects/store.ts";
import { FileEffectEvidence } from "../../apps/connector-host/src/evidence.ts";
import { publishOnce } from "../../apps/connector-host/src/publish.ts";
import type { TrustedPublisher } from "../../apps/connector-host/src/publish.ts";
import { hashJson } from "../../packages/internal-protocol/src/digest.ts";

const exec = promisify(execFile);

function dockerArgs(args: string[]) {
  const host = process.env.SUPER_AGENT_TEST_DOCKER_HOST;
  return host ? ["--host", host, ...args] : args;
}

function dockerEnv() {
  if (!process.env.SUPER_AGENT_TEST_DOCKER_HOST) return process.env;
  const env = { ...process.env };
  for (const name of ["DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_TLS", "DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH"]) delete env[name];
  return env;
}

function docker(container: string, utility: string, args: string[], input?: string): Promise<string> {
  const tools = {
    mysql: 'export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"; exec mysql -uroot "$@"',
    mysqldump: 'export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"; exec mysqldump -uroot "$@"',
    mysqlbinlog: 'exec mysqlbinlog "$@"',
  } as const;
  const script = tools[utility as keyof typeof tools];
  if (!script) throw new Error("Unsupported MySQL recovery utility");
  return new Promise((resolve, reject) => {
    const process = spawn("docker", dockerArgs(["exec", "-i", container, "sh", "-c", script, utility, ...args]), {
      env: dockerEnv(), stdio: ["pipe", "pipe", "pipe"], signal: AbortSignal.timeout(20_000),
    });
    let output = "";
    let errors = "";
    process.on("error", reject);
    process.stdin.on("error", (error) => { if (!process.killed && !(error as NodeJS.ErrnoException).code?.includes("PIPE")) reject(error); });
    process.stdout.on("data", (chunk: Buffer) => { output += chunk.toString("utf8"); });
    process.stderr.on("data", (chunk: Buffer) => { errors += chunk.toString("utf8"); });
    process.once("close", (status) => status === 0 ? resolve(output) : reject(new Error(`${utility} failed (${status}): ${errors}`)));
    process.stdin.end(input);
  });
}

test("a real MySQL backup and binary log rewind keeps restored authorization closed until independent restrictions are replayed", { timeout: 75_000 }, async () => {
  const databaseUrl = process.env.SUPER_AGENT_TEST_DATABASE_URL;
  const container = process.env.SUPER_AGENT_TEST_MYSQL_CONTAINER;
  if (!databaseUrl || !container || !/^super-agent-dev-mysql-[0-9]+$/.test(container)) {
    throw new Error("Provide the project MySQL development container and its isolated test database URL");
  }
  const user = decodeURIComponent(new URL(databaseUrl).username);
  if (!/^[a-zA-Z][a-zA-Z0-9_]{0,31}$/.test(user)) throw new Error("Invalid development database user");
  const label = randomUUID().replaceAll("-", "").slice(0, 12);
  const source = `sa_pitr_source_${label}`;
  const restored = `sa_pitr_restore_${label}`;
  const root = await mkdtemp(join(tmpdir(), "super-agent-pitr-"));
  const mysql = (args: string[], input?: string) => docker(container, "mysql", args, input);
  async function position() {
    const raw = await mysql(["-Ns", "-e", "SHOW BINARY LOG STATUS"]);
    const [file, position] = raw.trim().split(/\s+/);
    if (!file || !/^[-a-zA-Z0-9_.]+$/.test(file) || !position || !/^\d+$/.test(position)) {
      throw new Error("MySQL binary log position was unavailable");
    }
    return { file, position };
  }
  const sourceUrl = new URL(databaseUrl);
  const restoredUrl = new URL(databaseUrl);
  sourceUrl.pathname = "/" + source;
  restoredUrl.pathname = "/" + restored;
  const db = mysqlPool(sourceUrl.href);
  const recoveryDb = mysqlPool(restoredUrl.href);
  let server: ReturnType<typeof controlServer> | undefined;
  try {
    await mysql([], `CREATE DATABASE \`${source}\`; CREATE DATABASE \`${restored}\`;
      GRANT ALL ON \`${source}\`.* TO '${user}'@'%';
      GRANT ALL ON \`${restored}\`.* TO '${user}'@'%';`);
    await migrate(sourceUrl.href);
    const sourceIngress = new IngressStore(db);
    const scope = { tenantId: randomUUID(), workspaceId: randomUUID() };
    const connectorId = randomUUID();
    const userOwner = { ...scope, id: randomUUID() };
    await sourceIngress.register(scope, connectorId, "PITR source");
    await setPreference(db, userOwner, "locale", { expectedRevision: "0", value: "before", sourceId: connectorId });
    const businessId = randomUUID();
    const providerId = randomUUID();
    const executor = { ...scope, connectorId: providerId };
    const publisherEffects = new Map<string, number>();
    const publisher: TrustedPublisher = {
      async send({ executionId }) {
        publisherEffects.set(executionId, (publisherEffects.get(executionId) ?? 0) + 1);
        return { evidence: "Independent provider recorded execution" };
      },
      async lookup(executionId) {
        return publisherEffects.has(executionId)
          ? { outcome: "applied", evidence: "Provider retained the original execution" }
          : { outcome: "not_observed", evidence: "Provider has no matching execution" };
      },
    };
    const evidence = new FileEffectEvidence(join(root, "provider-ledger"));
    const preserve = evidence.preserve.bind(evidence);
    await sourceIngress.register(scope, businessId, "Case source");
    await sourceIngress.register(scope, providerId, "PITR simulated publisher");
    await createRule(db, scope, { connectorId: businessId, eventType: "test.report", recipientId: userOwner.id,
      target: "ticket", businessField: "month" });
    await sourceIngress.accept(scope, businessId, {
      externalId: "monthly-report", type: "test.report", schemaVersion: 1, payload: { month: "2026-11" },
    });
    assert(await runRuleConsumer(sourceIngress, scope, "routing"));
    const runtime = new TicketRuntime(db);
    const attempt = await runtime.claim(scope, randomUUID());
    assert(attempt);
    const outputId = randomUUID();
    const document = { posted: 341 };
    await runtime.submitOutput(scope, attempt, outputId, document);
    await runtime.verifyOutput(userOwner, outputId, randomUUID(), hashJson(document).toString("hex"), "accepted", "Verified totals");
    const liveEffects = new EffectStore(db, { async generation() { return "before-rewind"; } });
    const permissionId = await liveEffects.allow(scope, { connectorId: providerId, capability: "report.publish", version: 1, target: "sink" });
    const proposal = await liveEffects.propose(userOwner, { outputId, permissionId, slot: "monthly-publication", expiresAt: new Date(Date.now() + 60_000).toISOString() });
    const start = await position();
    const dump = await docker(container, "mysqldump", [
      "--single-transaction", "--set-gtid-purged=OFF", "--no-tablespaces", "--hex-blob", source,
    ]);
    const registered = await sourceIngress.accept(scope, connectorId, {
      externalId: "binlog-only-event", type: "test.accepted", schemaVersion: 1, payload: {},
    });
    const stop = await position();
    assert.equal(start.file, stop.file);
    assert.ok(Number(stop.position) > Number(start.position));
    const execution = await liveEffects.approve(userOwner, proposal.actionId, proposal.digest);
    const permit = await liveEffects.commitDispatch(scope, proposal.actionId);
    assert(permit);
    assert(await publishOnce(liveEffects, executor, publisher, proposal.actionId, permit, preserve));
    assert.equal(publisherEffects.get(execution), 1);
    await forgetPreference(db, userOwner, "locale", "1");
    await sourceIngress.disconnect(scope, connectorId);
    const journal = new FileRestrictionJournal(join(root, "independent"));
    while (await archiveOne(db, journal, scope)) { /* Drain the two restriction receipts. */ }
    const gateFile = join(root, "gate.json");
    await writeFile(gateFile, JSON.stringify({ generation: "recovery-2", open: [] }), { mode: 0o600 });

    await mysql([restored], dump);
    const [snapshot] = await recoveryDb.execute<RowDataPacket[]>("SELECT BIN_TO_UUID(id) AS id FROM connector_instances WHERE id=UUID_TO_BIN(?)", [connectorId]);
    assert.equal(snapshot[0]?.id, connectorId);
    const binlogArgs = [
      "--skip-gtids", `--rewrite-db=${source}->${restored}`, `--database=${restored}`,
      `--start-position=${start.position}`, `--stop-position=${stop.position}`,
    ];
    const client = process.env.SUPER_AGENT_TEST_MYSQLBINLOG;
    let replay: string;
    if (client) {
      const path = join(root, start.file);
      await exec("docker", dockerArgs(["cp", `${container}:/var/lib/mysql/${start.file}`, path]), {
        env: dockerEnv(), timeout: 20_000,
      });
      replay = (await exec(client, [...binlogArgs, path], { timeout: 20_000, maxBuffer: 16 * 1024 * 1024 })).stdout;
    } else {
      replay = await docker(container, "mysqlbinlog", [...binlogArgs, `/var/lib/mysql/${start.file}`]);
    }
    await mysql([restored], replay);
    const [edges] = await recoveryDb.execute<RowDataPacket[]>(
      `SELECT queue_name FROM event_work WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND event_id=UUID_TO_BIN(?) ORDER BY queue_name`,
      [scope.tenantId, scope.workspaceId, registered.eventId],
    );
    assert.deepEqual(edges.map((row) => row.queue_name), ["attention", "routing"]);
    const [before] = await recoveryDb.execute<RowDataPacket[]>("SELECT state FROM connector_instances WHERE id=UUID_TO_BIN(?)", [connectorId]);
    assert.equal(before[0]?.state, "active");
    const recoveredEffect = new EffectStore(recoveryDb, { async generation() { return "recovery-2"; } });
    assert.equal((await recoveredEffect.status(userOwner, proposal.actionId)).executionId, null);
    const [earlier] = await evidence.records(executor);
    assert.equal(earlier?.executionId, execution);
    assert.equal((await publisher.lookup(earlier!.executionId)).outcome, "applied");
    const recoveredIngress = new IngressStore(recoveryDb);
    const workerId = randomUUID();
    server = controlServer({
      ingress: recoveredIngress, runtime: new TicketRuntime(recoveryDb),
      recovery: fileRecoveryAccess(gateFile, "recovery-2"),
      identify: ({ authorization }) => {
        if (authorization === "input") return { ...scope, id: connectorId, kind: "connector", connectorId };
        if (authorization === "worker") return { ...scope, id: workerId, kind: "worker" };
        return { ...userOwner, kind: "user" };
      },
      inbox: (user) => readInbox(recoveryDb, user),
      async ready() { await recoveryDb.query("SELECT 1"); },
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const address = server.address();
    assert(address && typeof address === "object");
    const origin = `http://127.0.0.1:${address.port}`;
    const request = () => fetch(`${origin}/v1/ingress/${connectorId}`, {
      method: "POST", headers: { authorization: "input", "content-type": "application/json" },
      body: JSON.stringify({ externalId: "late-replay", type: "test.accepted", schemaVersion: 1, payload: {} }),
    });
    assert.equal((await request()).status, 409);
    assert.equal((await fetch(`${origin}/v1/inbox`)).status, 409);
    assert.equal((await fetch(`${origin}/internal/v1/turns/claim`, { method: "POST", headers: { authorization: "worker" } })).status, 409);
    const replayed = await exec(process.execPath, ["apps/control/src/replay-restrictions.ts", scope.tenantId, scope.workspaceId], {
      env: { ...process.env, SUPER_AGENT_RECOVERY_DATABASE_URL: restoredUrl.href, SUPER_AGENT_RECOVERY_CONTROL_PATH: gateFile,
        SUPER_AGENT_RECOVERY_JOURNAL_DIR: join(root, "independent"), SUPER_AGENT_PROCESS_GENERATION: "recovery-2" },
      timeout: 10_000,
    });
    assert.equal(JSON.parse(replayed.stdout).replayed, 2);
    const [after] = await recoveryDb.execute<RowDataPacket[]>("SELECT state FROM connector_instances WHERE id=UUID_TO_BIN(?)", [connectorId]);
    assert.equal(after[0]?.state, "revoked");
    const [forgotten] = await recoveryDb.query<RowDataPacket[]>("SELECT state,preference_value FROM user_preferences");
    assert.deepEqual(forgotten[0], { state: "forgotten", preference_value: null });
    await assert.rejects(() => fileOutboundPolicy(gateFile).generation(scope), { code: "outbound_frozen" });
    await writeFile(gateFile, JSON.stringify({ generation: "recovery-2", open: [{ ...scope, direction: "read" }] }));
    assert.equal((await fetch(`${origin}/v1/inbox`)).status, 200);
    assert.equal((await request()).status, 409);
    await writeFile(gateFile, JSON.stringify({ generation: "recovery-2", open: [{ ...scope, direction: "ingress" }] }));
    assert.equal((await request()).status, 403);
    await writeFile(gateFile, JSON.stringify({ generation: "recovery-3", open: [{ ...scope, direction: "read" }] }));
    assert.equal((await fetch(`${origin}/v1/inbox`)).status, 409);
    // Exercise the independent protection even if a restored proposal is mistakenly approved again.
    const duplicateExecution = await recoveredEffect.approve(userOwner, proposal.actionId, proposal.digest);
    assert.notEqual(duplicateExecution, execution);
    const duplicatePermit = await recoveredEffect.commitDispatch(scope, proposal.actionId);
    assert(duplicatePermit);
    assert(await publishOnce(recoveredEffect, executor, publisher, proposal.actionId, duplicatePermit, preserve));
    assert.deepEqual([...publisherEffects], [[execution, 1]]);
  } finally {
    if (server) await new Promise<void>((resolve, reject) => server!.close((error) => error ? reject(error) : resolve()));
    await db.end();
    await recoveryDb.end();
    await mysql([], `DROP DATABASE IF EXISTS \`${source}\`; DROP DATABASE IF EXISTS \`${restored}\`;`);
    await rm(root, { recursive: true });
  }
});
