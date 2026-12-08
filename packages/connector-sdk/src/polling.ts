import { z } from "zod";
import { sourceEventSchema, uuidSchema } from "./events.ts";

const ordinal = z.string().regex(/^(0|[1-9][0-9]{0,19})$/);
export const streamKeySchema = z.string().min(1).refine((value) => Buffer.byteLength(value) <= 160);
export const cursorSchema = z.string().refine((value) => Buffer.byteLength(value) <= 4096).nullable();

export const positionSchema = z.strictObject({
  generation: ordinal,
  revision: ordinal,
  cursor: cursorSchema,
});

export const pollBatchSchema = z.strictObject({
  stream: streamKeySchema,
  lease: uuidSchema,
  batchId: uuidSchema,
  expected: positionSchema,
  nextCursor: cursorSchema,
  events: z.array(sourceEventSchema).max(250),
});

export type CursorPosition = z.infer<typeof positionSchema>;
export type PollBatch = z.infer<typeof pollBatchSchema>;

export interface PollReceipt {
  eventIds: string[];
  position: CursorPosition;
}

export interface PollGrant {
  stream: string;
  lease: string;
  position: CursorPosition;
}
