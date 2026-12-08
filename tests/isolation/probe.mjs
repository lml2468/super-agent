import assert from "node:assert/strict";
import { createHash, randomBytes, timingSafeEqual } from "node:crypto";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";

const path = "/credential/provider";
const mode = process.argv[2];
const listen = (handler) => createServer(handler).listen(8080, "0.0.0.0");
const hash = (value) => createHash("sha256").update(value).digest();
if (mode === "init") {
  writeFileSync(path, randomBytes(32).toString("hex"), { flag: "wx", mode: 0o400 });
} else if (mode === "control") {
  listen((_, response) => { response.writeHead(200); response.end("control"); });
} else if (mode === "provider") {
  const expected = hash("Bearer " + readFileSync(path, "utf8"));
  let effects = 0;
  listen((request, response) => {
    if (request.url === "/health") { response.writeHead(200); response.end(); return; }
    const valid = timingSafeEqual(expected, hash(request.headers.authorization ?? ""));
    if (!valid) { response.writeHead(403); response.end(); return; }
    if (request.method === "POST" && request.url === "/write") effects++;
    response.writeHead(200); response.end(JSON.stringify({ effects }));
  });
} else if (mode === "connector") {
  assert(!existsSync(path));
  const response = await fetch("http://control:8080/", { signal: AbortSignal.timeout(2500) });
  assert.equal(await response.text(), "control");
  const direct = process.env.SUPER_AGENT_TEST_PROVIDER_IP;
  assert.match(direct ?? "", /^\d+\.\d+\.\d+\.\d+$/);
  await assert.rejects(() => fetch(`http://${direct}:8080/write`, { method: "POST", signal: AbortSignal.timeout(2500) }));
  console.log("Connector reached control and had neither the credential nor a route to the provider");
} else if (mode === "executor") {
  const state = await fetch("http://control:8080/", { signal: AbortSignal.timeout(2500) });
  assert.equal(await state.text(), "control");
  const call = (path, options = {}) => fetch(`http://provider:8080${path}`, { ...options, signal: AbortSignal.timeout(2500) });
  assert.equal((await call("/write", { method: "POST" })).status, 403);
  const headers = { authorization: "Bearer " + readFileSync(path, "utf8") };
  assert.equal((await (await call("/count", { headers })).json()).effects, 0);
  assert.equal((await call("/write", { method: "POST", headers })).status, 200);
  assert.equal((await (await call("/count", { headers })).json()).effects, 1);
  console.log("Executor reached both networks and exactly one accepted write used the mounted credential");
} else if (mode === "health") {
  const health = await fetch("http://127.0.0.1:8080/health", { signal: AbortSignal.timeout(1000) });
  assert.equal(health.status, 200);
} else {
  throw new Error("Unknown isolation probe role");
}
