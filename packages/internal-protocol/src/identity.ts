export interface Scope {
  tenantId: string;
  workspaceId: string;
}

const fields = { id: uuidSchema, tenantId: uuidSchema, workspaceId: uuidSchema };
export const actorSchema = z.discriminatedUnion("kind", [
  z.strictObject({ ...fields, kind: z.literal("connector"), connectorId: uuidSchema }),
  z.strictObject({ ...fields, kind: z.literal("scheduler") }),
  z.strictObject({ ...fields, kind: z.literal("worker") }),
  z.strictObject({ ...fields, kind: z.literal("router") }),
  z.strictObject({ ...fields, kind: z.literal("admin") }),
  z.strictObject({ ...fields, kind: z.literal("dispatcher") }),
  z.strictObject({ ...fields, kind: z.literal("executor"), connectorId: uuidSchema }),
  z.strictObject({ ...fields, kind: z.literal("user") }),
]);
export type Actor = z.infer<typeof actorSchema>;

export interface WorkClaim {
  id: string;
  claimId: string;
  queue: "attention" | "routing";
  eventId: string;
}
import { z } from "zod";
import { uuidSchema } from "../../connector-sdk/src/events.ts";
