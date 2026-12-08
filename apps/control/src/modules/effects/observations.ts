import type { EffectObservation } from "../../../../../packages/internal-protocol/src/effects.ts";

export type EffectStatus = "ready" | "dispatching" | "blocked" | "succeeded" | "failed" | "unknown";
export type EffectValue = "none" | "applied" | "unknown";

export interface EffectResult {
  state: EffectStatus;
  effect: EffectValue;
  conflict: boolean;
}

export function applyObservation(current: EffectResult, input: EffectObservation["outcome"]): EffectResult {
  if (current.conflict) return current;
  if (input === "applied") {
    const conflict = current.state === "failed";
    return { state: conflict ? "unknown" : "succeeded", effect: "applied", conflict };
  }
  if (input === "definite_none") {
    if (current.effect === "applied") return { state: "unknown", effect: "applied", conflict: true };
    return { state: "failed", effect: "none", conflict: false };
  }
  if (current.state === "dispatching") return { state: "unknown", effect: "unknown", conflict: false };
  return current;
}
