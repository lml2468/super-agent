import assert from "node:assert/strict";
import { generateKeyPairSync, randomUUID, sign } from "node:crypto";
import { test } from "node:test";
import { authorizeProviderRetry, proofMessage } from "../../apps/control/src/modules/effects/retry-proof.ts";
import type { ProviderRetryProof } from "../../apps/control/src/modules/effects/retry-proof.ts";

const { privateKey, publicKey } = generateKeyPairSync("ed25519");
const scope = {
  tenantId: randomUUID(), workspaceId: randomUUID(), connectorId: randomUUID(), executionId: randomUUID(),
  priorPermitId: randomUUID(), capability: "artifact.publish", version: 1, approvalDigest: "a".repeat(64),
  firstPermitAt: "2026-12-08T10:00:00Z",
};
const now = "2026-12-08T10:00:20Z";
const common = { ...scope, issuedAt: "2026-12-08T10:00:15Z", proofExpiresAt: "2026-12-08T10:00:40Z" };
const { firstPermitAt: _firstPermitAt, ...proofKeys } = common;
const idempotency = {
  ...proofKeys,
  kind: "provider_idempotency", remoteKey: scope.executionId, providerEnforcesAdmissionExpiry: true,
  coverageStart: "2026-12-08T09:59:55Z", coverageEnd: "2026-12-08T10:00:59Z",
  oldAdmissionEnds: "2026-12-08T10:00:55Z", newAdmissionEnds: "2026-12-08T10:00:35Z",
} satisfies ProviderRetryProof;
const seal = (proof: ProviderRetryProof) => sign(null, proofMessage(proof), privateKey);

test("remote proof must cover late arrivals of both requests and the exact execution identity", () => {
  assert.equal(authorizeProviderRetry(scope, publicKey, idempotency, seal(idempotency), now).providerNotAfter, "2026-12-08T10:00:35.000000Z");
  const expiresBeforeLateArrival = { ...idempotency, oldAdmissionEnds: "2026-12-08T10:01:01Z" };
  assert.throws(() => authorizeProviderRetry(scope, publicKey, expiresBeforeLateArrival, seal(expiresBeforeLateArrival), now),
    { code: "retry_evidence" });
  assert.throws(() => authorizeProviderRetry({ ...scope, executionId: randomUUID() }, publicKey, idempotency, seal(idempotency), now),
    { code: "retry_evidence" });
  assert.throws(() => authorizeProviderRetry(scope, publicKey, { kind: "not_observed" }, seal(idempotency), now),
    { code: "retry_evidence" });
});

test("fence proof requires permanent rejection and proof of no prior effect", () => {
  const fence = {
    ...proofKeys, kind: "provider_fence", oldRequestPermanentlyRejected: true,
    oldEffectDidNotOccur: true, providerFence: "replacement-fence", newAdmissionEnds: "2026-12-08T10:00:50Z",
  } satisfies ProviderRetryProof;
  assert.deepEqual(authorizeProviderRetry(scope, publicKey, fence, seal(fence), now), {
    kind: "provider_fence", providerFence: "replacement-fence", providerNotAfter: "2026-12-08T10:00:40.000000Z",
  });
  assert.throws(() => authorizeProviderRetry(scope, publicKey, { ...fence, oldEffectDidNotOccur: false }, seal(fence), now),
    { code: "retry_evidence" });
});
