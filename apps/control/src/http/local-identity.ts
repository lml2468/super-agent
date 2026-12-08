import { createHash, timingSafeEqual } from "node:crypto";
import { z } from "zod";
import { actorSchema } from "../../../../packages/internal-protocol/src/identity.ts";
import type { Actor } from "../../../../packages/internal-protocol/src/identity.ts";
import { Problem } from "../platform/problem.ts";

const principals = z.array(z.looseObject({ sha256: z.string().regex(/^[a-fA-F0-9]{64}$/) })).min(1);

export type IdentityHeaders = { authorization?: string | undefined };
export type Identify = (headers: IdentityHeaders) => Actor | Promise<Actor>;

export function localIdentity(config: unknown): (headers: IdentityHeaders) => Actor {
  const registered = principals.parse(config).map(({ sha256, ...actor }) => ({
    digest: Buffer.from(sha256, "hex"),
    actor: actorSchema.parse(actor),
  }));
  if (new Set(registered.map(({ digest }) => digest.toString("hex"))).size !== registered.length) {
    throw new Error("Local credentials must not be shared between principals");
  }
  return (headers) => {
    const match = /^Bearer (\S+)$/i.exec(headers.authorization ?? "");
    if (!match?.[1] || Buffer.byteLength(match[1]) > 2048) {
      throw new Problem(401, "authentication_required", "Authentication required");
    }
    const actual = createHash("sha256").update(match[1]).digest();
    const record = registered.find(({ digest }) => timingSafeEqual(actual, digest));
    if (!record) throw new Problem(401, "authentication_required", "Authentication required");
    return record.actor;
  };
}
