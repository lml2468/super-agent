import { verify } from "node:crypto";
import type { KeyObject } from "node:crypto";
import { Temporal } from "@js-temporal/polyfill";
import { z } from "zod";
import { uuidSchema } from "../../../../../packages/connector-sdk/src/events.ts";
import { canonicalJson } from "../../platform/digest.ts";
import { Problem } from "../../platform/problem.ts";
import type { RetryAuthorization } from "../../../../../packages/internal-protocol/src/effects.ts";

const time = z.iso.datetime({ offset: true });
const binding = {
  tenantId: uuidSchema,
  workspaceId: uuidSchema,
  connectorId: uuidSchema,
  executionId: uuidSchema,
  priorPermitId: uuidSchema,
  capability: z.string().max(127),
  version: z.number().int().positive(),
  approvalDigest: z.string().regex(/^[a-f0-9]{64}$/),
  issuedAt: time,
  proofExpiresAt: time,
};
const proofSchema = z.discriminatedUnion("kind", [
  z.strictObject({
    ...binding,
    kind: z.literal("provider_idempotency"),
    remoteKey: uuidSchema,
    coverageStart: time,
    coverageEnd: time,
    oldAdmissionEnds: time,
    newAdmissionEnds: time,
    providerEnforcesAdmissionExpiry: z.literal(true),
  }),
  z.strictObject({
    ...binding,
    kind: z.literal("provider_fence"),
    oldRequestPermanentlyRejected: z.literal(true),
    oldEffectDidNotOccur: z.literal(true),
    providerFence: z.string().min(1).max(1000),
    newAdmissionEnds: time,
  }),
]);

export type ProviderRetryProof = z.infer<typeof proofSchema>;
interface RetryScope {
  tenantId: string;
  workspaceId: string;
  connectorId: string;
  executionId: string;
  priorPermitId: string;
  capability: string;
  version: number;
  approvalDigest: string;
  firstPermitAt: string;
}

export function proofMessage(proof: ProviderRetryProof): Buffer {
  return Buffer.from("super-agent-provider-retry-v1\n" + canonicalJson(proof), "utf8");
}

export function authorizeProviderRetry(scope: RetryScope, key: KeyObject, evidence: unknown, signature: Buffer, current: string): RetryAuthorization {
  const checked = proofSchema.safeParse(evidence);
  const deny = () => new Problem(409, "retry_evidence", "Remote retry protection could not be established");
  if (!checked.success || !verify(null, proofMessage(checked.data), key, signature)) throw deny();
  const proof = checked.data;
  if (proof.tenantId !== scope.tenantId || proof.workspaceId !== scope.workspaceId || proof.connectorId !== scope.connectorId
    || proof.executionId !== scope.executionId || proof.priorPermitId !== scope.priorPermitId
    || proof.capability !== scope.capability || proof.version !== scope.version || proof.approvalDigest !== scope.approvalDigest) {
    throw deny();
  }

  const order = (first: string, second: string) => Temporal.Instant.compare(first, second);
  if (order(proof.issuedAt, current) > 0 || order(proof.proofExpiresAt, current) <= 0) throw deny();
  const deadline = order(proof.proofExpiresAt, proof.newAdmissionEnds) < 0 ? proof.proofExpiresAt : proof.newAdmissionEnds;
  if (order(deadline, current) <= 0) throw deny();
  const providerNotAfter = Temporal.Instant.from(deadline).toString({ smallestUnit: "microsecond" });
  if (proof.kind === "provider_fence") {
    return { kind: proof.kind, providerFence: proof.providerFence, providerNotAfter };
  }
  if (proof.remoteKey !== scope.executionId || order(proof.coverageStart, scope.firstPermitAt) > 0
    || order(proof.oldAdmissionEnds, scope.firstPermitAt) < 0 || order(proof.oldAdmissionEnds, proof.coverageEnd) > 0
    || order(proof.newAdmissionEnds, proof.coverageEnd) > 0) throw deny();
  return { kind: proof.kind, providerNotAfter };
}
