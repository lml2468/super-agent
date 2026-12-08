import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { test } from "node:test";
import { sourceEventSchema } from "../../packages/connector-sdk/src/events.ts";
import { canonicalJson, hashJson } from "../../apps/control/src/platform/digest.ts";
import { localIdentity } from "../../apps/control/src/http/local-identity.ts";

test("event hashing is stable across object key ordering and keeps array order", () => {
  assert.equal(canonicalJson({ b: true, a: [1, 2] }), '{"a":[1,2],"b":true}');
  assert.deepEqual(hashJson({ b: 2, a: { sign: "✓", n: 1 } }), hashJson({ a: { n: 1, sign: "✓" }, b: 2 }));
  assert.notDeepEqual(hashJson([1, 2]), hashJson([2, 1]));
});

test("event schema rejects actor scope claims and enforces byte limits for source keys", () => {
  const event = { externalId: "receipt", type: "monitor.alert", schemaVersion: 1, payload: {} };
  assert.equal(sourceEventSchema.safeParse(event).success, true);
  assert.equal(sourceEventSchema.safeParse({ ...event, workspaceId: randomUUID() }).success, false);
  assert.equal(sourceEventSchema.safeParse({ ...event, externalId: "限".repeat(86) }).success, false);
  assert.equal(sourceEventSchema.safeParse({ ...event, revision: "" }).success, false);
});

test("local principal mapping establishes connector scope from one credential", () => {
  const token = randomUUID();
  const actor = { id: randomUUID(), tenantId: randomUUID(), workspaceId: randomUUID(), connectorId: randomUUID(), kind: "connector" };
  const record = { ...actor, sha256: createHash("sha256").update(token).digest("hex") };
  const identify = localIdentity([record]);
  assert.deepEqual(identify({ authorization: "Bearer " + token }), actor);
  assert.throws(() => identify({ authorization: "Bearer " + randomUUID() }), { status: 401 });
  assert.throws(() => localIdentity([record, { ...record, id: randomUUID() }]), /must not be shared/);
});
