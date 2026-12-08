import { randomUUID } from "node:crypto";
import type { EffectExecutionPort, ExecutorIdentity, Publication, RetryAuthorization } from "../../../packages/internal-protocol/src/effects.ts";

export interface TrustedPublisher {
  send(publication: Publication): Promise<{ evidence: string }>;
  sendProtected?(publication: Publication, protection: RetryAuthorization): Promise<{ evidence: string }>;
  lookup(executionId: string): Promise<{ outcome: "applied" | "not_observed"; evidence: string }>;
}

export async function publishOnce(
  effects: Pick<EffectExecutionPort, "consume" | "record">,
  identity: ExecutorIdentity,
  publisher: TrustedPublisher,
  actionId: string,
  dispatchId: string,
  preserve?: (identity: ExecutorIdentity, publication: Publication) => Promise<void>,
): Promise<boolean> {
  const publication = await effects.consume(identity, actionId, dispatchId);
  if (!publication) return false;
  let result: { evidence: string };
  try {
    await preserve?.(identity, publication);
    if (publication.retry) {
      if (!publisher.sendProtected) throw new Error("Trusted provider transport does not support the required protection");
      result = await publisher.sendProtected(publication, publication.retry);
    } else {
      result = await publisher.send(publication);
    }
  } catch {
    await effects.record(identity, actionId, publication.executionId, {
      id: randomUUID(), outcome: "unknown", evidence: "Transport did not confirm the effect",
    });
    return true;
  }
  await effects.record(identity, actionId, publication.executionId, {
    id: randomUUID(), outcome: "applied", evidence: result.evidence,
  });
  return true;
}

export async function reconcilePublication(
  effects: Pick<EffectExecutionPort, "record">,
  identity: ExecutorIdentity,
  publisher: TrustedPublisher,
  actionId: string,
  executionId: string,
): Promise<void> {
  const result = await publisher.lookup(executionId);
  await effects.record(identity, actionId, executionId, { id: randomUUID(), ...result });
}
