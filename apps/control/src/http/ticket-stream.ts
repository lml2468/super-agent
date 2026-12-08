import type { IncomingMessage, ServerResponse } from "node:http";
import { once } from "node:events";
import { setTimeout as sleep } from "node:timers/promises";
import type { Actor } from "../../../../packages/internal-protocol/src/identity.ts";
import { Problem } from "../platform/problem.ts";

type Owner = Extract<Actor, { kind: "user" }>;
export interface TimelineItem {
  cursor: string;
}
export type ReadTimeline = (user: Owner, ticketId: string, after: string) => Promise<TimelineItem[]>;

export function sequence(ticketId: string, cursor: string | null): string {
  if (!cursor) return "0";
  const prefix = ticketId + ":";
  const value = cursor.slice(prefix.length);
  if (!cursor.startsWith(prefix) || !/^\d{1,20}$/.test(value)) {
    throw new Problem(409, "event_cursor_scope", "Cursor does not belong to this ticket");
  }
  return value;
}

export async function streamTicket(
  request: IncomingMessage, response: ServerResponse, ticketId: string, authorize: () => Owner | Promise<Owner>, read: ReadTimeline,
) {
  let cursor = sequence(ticketId, typeof request.headers["last-event-id"] === "string" ? request.headers["last-event-id"] : null);
  let items = await read(await authorize(), ticketId, cursor);
  const controller = new AbortController();
  const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(25_000)]);
  response.once("close", () => controller.abort());
  response.writeHead(200, {
    "content-type": "text/event-stream; charset=utf-8", "cache-control": "no-store",
    connection: "keep-alive", "x-accel-buffering": "no",
  });
  response.flushHeaders();
  try {
    while (!signal.aborted) {
      for (const item of items) {
        if (signal.aborted) return;
        cursor = sequence(ticketId, item.cursor);
        if (!response.write(`id: ${item.cursor}\ndata: ${JSON.stringify(item)}\n\n`)) {
          await once(response, "drain", { signal });
        }
      }
      await sleep(350, undefined, { signal });
      items = await read(await authorize(), ticketId, cursor);
    }
  } catch (error) {
    if (!signal.aborted && !(error instanceof Problem && (error.status === 401 || error.status === 403 || error.status === 404 || error.code === "recovery_frozen"))) {
      console.error("Ticket event stream interrupted", error instanceof Error ? error.name : "unknown");
    }
  } finally {
    response.end();
  }
}
