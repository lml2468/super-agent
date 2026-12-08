import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";
import { fileRecoveryAccess } from "../../platform/recovery/access.ts";

export interface OutboundPolicy {
  generation(scope: Scope): Promise<string>;
}

export function fileOutboundPolicy(path: string, processGeneration?: string): OutboundPolicy {
  const access = fileRecoveryAccess(path, processGeneration);
  return { generation: (scope) => access(scope, "dispatch") };
}
