import { z } from "zod";

export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };

export const jsonSchema: z.ZodType<Json> = z.lazy(() =>
  z.union([z.null(), z.boolean(), z.number(), z.string(), z.array(jsonSchema), z.record(z.string(), jsonSchema)]),
);

export const uuidSchema = z.uuid().transform((value) => value.toLowerCase());

function boundedUtf8(maxBytes: number) {
  return z.string().min(1).refine((value) => Buffer.byteLength(value) <= maxBytes);
}

export const sourceEventSchema = z.strictObject({
  externalId: boundedUtf8(255),
  revision: boundedUtf8(128).optional(),
  type: z.string().min(1).max(127).regex(/^[a-z][a-z0-9._-]*$/),
  schemaVersion: z.number().int().min(1).max(65535),
  occurredAt: z.iso.datetime({ offset: true }).optional(),
  subject: z.strictObject({
    kind: boundedUtf8(127),
    externalId: boundedUtf8(255),
    version: boundedUtf8(128).optional(),
  }).optional(),
  payload: jsonSchema,
});

export type SourceEvent = z.infer<typeof sourceEventSchema>;

export function eventDocument(event: SourceEvent): Json {
  return {
    externalId: event.externalId,
    type: event.type,
    schemaVersion: event.schemaVersion,
    payload: event.payload,
    ...(event.revision !== undefined ? { revision: event.revision } : {}),
    ...(event.occurredAt !== undefined ? { occurredAt: event.occurredAt } : {}),
    ...(event.subject !== undefined ? {
      subject: {
        kind: event.subject.kind,
        externalId: event.subject.externalId,
        ...(event.subject.version !== undefined ? { version: event.subject.version } : {}),
      },
    } : {}),
  };
}

export interface IntakeReceipt {
  eventId: string;
}

export interface EventSink {
  accept(event: SourceEvent): Promise<IntakeReceipt>;
}
