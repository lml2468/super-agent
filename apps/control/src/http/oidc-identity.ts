import { createLocalJWKSet, jwtVerify } from "jose";
import { z } from "zod";
import { actorSchema } from "../../../../packages/internal-protocol/src/identity.ts";
import { Problem } from "../platform/problem.ts";
import type { Identify } from "./local-identity.ts";

const authoritySchema = z.strictObject({
  issuer: z.url({ protocol: /^https$/ }),
  audience: z.string().min(1),
  jwks: z.strictObject({
    keys: z.array(z.looseObject({ kty: z.string(), kid: z.string().min(1) })).min(1).max(30),
  }),
  subjects: z.array(z.strictObject({ sub: z.string().min(1).max(512), actor: actorSchema })).min(1),
});

export function oidcIdentity(config: unknown): Identify {
  const { issuer, audience, jwks, subjects } = authoritySchema.parse(config);
  const bySubject = new Map(subjects.map(({ sub, actor }) => [sub, actor]));
  if (bySubject.size !== subjects.length) throw new Error("An issuer subject must map to exactly one principal");
  if (new Set(jwks.keys.map((key) => key.kid)).size !== jwks.keys.length || jwks.keys.some((key) => "d" in key || "k" in key)) {
    throw new Error("OIDC verification requires distinct public keys");
  }
  const resolveKey = createLocalJWKSet(jwks);
  return async (headers) => {
    const token = /^Bearer ([A-Za-z0-9._-]+)$/i.exec(headers.authorization ?? "")?.[1];
    if (!token || token.length > 8192) throw new Problem(401, "authentication_required", "Authentication required");
    try {
      const { payload, protectedHeader } = await jwtVerify(token, resolveKey, {
        issuer, audience, typ: "at+jwt", algorithms: ["RS256", "ES256"],
        requiredClaims: ["sub", "iat", "exp"], maxTokenAge: "10 minutes", clockTolerance: "5 seconds",
      });
      if (!protectedHeader.kid || !payload.sub) throw new Error("Incomplete access token");
      const actor = bySubject.get(payload.sub);
      if (actor) return actor;
    } catch {
      throw new Problem(401, "authentication_required", "Authentication required");
    }
    throw new Problem(401, "authentication_required", "Authentication required");
  };
}
