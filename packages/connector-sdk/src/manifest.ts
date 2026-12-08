import { z } from "zod";

export const typeKey = z.string().regex(/^[a-z][a-z0-9._-]{0,126}$/);
export const schemaVersion = z.number().int().min(1).max(65535);
const declared = z.strictObject({ type: typeKey, version: schemaVersion });
export const connectorManifestSchema = z.strictObject({
  version: z.literal(1),
  modes: z.array(z.enum(["push", "poll", "queue", "manual", "schedule"])).min(1).max(5),
  inputs: z.array(declared).max(128),
  effects: z.array(z.strictObject({ capability: typeKey, version: schemaVersion })).max(128),
});
export type ConnectorManifest = z.infer<typeof connectorManifestSchema>;
