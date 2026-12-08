import type { Json } from "../../connector-sdk/src/events.ts";
import type { Scope } from "./identity.ts";

export interface EffectCapability {
  connectorId: string;
  capability: string;
  version: number;
  target: string;
}

export interface Publication {
  actionId: string;
  executionId: string;
  operationKey: string;
  capability: EffectCapability;
  document: Json;
  retry?: RetryAuthorization;
}

export type RetryAuthorization =
  | { kind: "provider_idempotency"; providerNotAfter: string }
  | { kind: "provider_fence"; providerNotAfter: string; providerFence: string };

export type ExecutorIdentity = Scope & { connectorId: string };

export interface EffectObservation {
  id: string;
  outcome: "applied" | "definite_none" | "unknown" | "not_observed";
  evidence: string;
}

export interface EffectExecutionPort {
  consume(identity: ExecutorIdentity, actionId: string, permitId: string): Promise<Publication | undefined>;
  record(identity: ExecutorIdentity, actionId: string, executionId: string, observation: EffectObservation): Promise<void>;
}
