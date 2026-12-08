import type { TrustedPublisher } from "../../apps/connector-host/src/publish.ts";

export function createPublisher(): TrustedPublisher {
  const provider = process.env.SUPER_AGENT_TEST_PROVIDER;
  if (!provider) throw new Error("Missing mock provider origin");
  return {
    async send(publication) {
      const response = await fetch(new URL(`/effects/${publication.executionId}`, provider), {
        method: "POST", body: JSON.stringify(publication.document), redirect: "error", signal: AbortSignal.timeout(3000),
      });
      if (!response.ok) throw new Error("Simulated provider returned an error");
      return response.json() as Promise<{ evidence: string }>;
    },
    async lookup(executionId) {
      const response = await fetch(new URL(`/effects/${executionId}`, provider), { redirect: "error", signal: AbortSignal.timeout(3000) });
      if (!response.ok) throw new Error("Simulated lookup returned an error");
      return response.json() as Promise<{ outcome: "applied" | "not_observed"; evidence: string }>;
    },
  };
}
