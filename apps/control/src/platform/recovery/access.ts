import { readFile } from "node:fs/promises";
import { z } from "zod";
import { uuidSchema } from "../../../../../packages/connector-sdk/src/events.ts";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";
import { Problem } from "../problem.ts";

const directions = z.enum(["ingress", "read", "prepare", "schedule", "dispatch", "reconcile"]);
const generation = z.string().regex(/^[a-z0-9-]{1,64}$/);
export const recoveryConfigSchema = z.strictObject({
  generation,
  open: z.array(z.strictObject({ tenantId: uuidSchema, workspaceId: uuidSchema, direction: directions })),
});
export type RecoveryDirection = z.infer<typeof directions>;
export type RecoveryAccess = (scope: Scope, direction: RecoveryDirection) => Promise<string>;

export function fileRecoveryAccess(path: string | undefined, processGeneration?: string): RecoveryAccess {
  const expected = processGeneration === undefined ? undefined : generation.parse(processGeneration);
  return async (scope, direction) => {
    try {
      if (path) {
        const policy = recoveryConfigSchema.parse(JSON.parse(await readFile(path, "utf8")));
        if ((expected === undefined || expected === policy.generation) && policy.open.some((item) =>
          item.direction === direction && item.tenantId === scope.tenantId && item.workspaceId === scope.workspaceId,
        )) return policy.generation;
      }
    } catch {
      // An unreadable or invalid statement of approval has no authority.
    }
    throw new Problem(409, direction === "dispatch" ? "outbound_frozen" : "recovery_frozen", "Scope is closed in the current recovery generation");
  };
}
