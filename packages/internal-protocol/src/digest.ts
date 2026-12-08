import { createHash } from "node:crypto";
import type { Json } from "../../connector-sdk/src/events.ts";

export function canonicalJson(value: Json): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) return "[" + value.map(canonicalJson).join(",") + "]";
  return "{" + Object.keys(value).sort().map((key) => JSON.stringify(key) + ":" + canonicalJson(value[key]!)).join(",") + "}";
}

export function hashJson(value: Json): Buffer {
  return createHash("sha256").update(canonicalJson(value)).digest();
}
