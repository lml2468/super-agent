import { z } from "zod";
import { uuidSchema } from "../../connector-sdk/src/events.ts";
import type { Json } from "../../connector-sdk/src/events.ts";

const field = z.string().regex(/^[a-zA-Z][a-zA-Z0-9_]{0,62}$/);
export const semanticType = z.string().regex(/^[a-z][a-z0-9._-]{0,126}$/);
export const projectionSchema = z.strictObject({ fields: z.array(field).min(1).max(12) });
export const assessmentSchema = z.strictObject({
  disposition: z.enum(["digest", "silent", "review"]),
  severity: z.enum(["low", "moderate", "high", "unknown"]),
  confidence: z.number().min(0).max(1),
  evidence: z.array(field).max(12),
});
export const assessmentClaim = z.strictObject({
  eventId: uuidSchema, claimId: uuidSchema, eventType: semanticType,
  facts: z.record(field, z.union([z.string().max(512), z.number(), z.boolean()])),
});

export function projectFacts(payload: Json, fields: string[]) {
  const facts: Record<string, string | boolean | number> = Object.create(null);
  if (payload === null || typeof payload !== "object" || Array.isArray(payload)) return facts;
  for (const field of fields) {
    const value = Object.hasOwn(payload, field) ? payload[field] : undefined;
    if ((typeof value === "string" && value.length <= 512) || typeof value === "number" || typeof value === "boolean") facts[field] = value;
  }
  return facts;
}
