import type { Json } from "../../connector-sdk/src/events.ts";

export interface AttemptLease {
  ticketId: string;
  turnId: string;
  attemptId: string;
  workerId: string;
  epoch: string;
}

export interface WaitRequest {
  id: string;
  prompt: string;
  deadlineAt: string;
  checkpoint: Json;
  actionId?: string | undefined;
}

export interface ResolvedWait {
  id: string;
  state: "answered" | "timed_out";
  checkpoint: Json;
  answer: string | null;
}
