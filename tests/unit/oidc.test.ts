import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import { exportJWK, generateKeyPair, SignJWT } from "jose";
import { oidcIdentity } from "../../apps/control/src/http/oidc-identity.ts";

test("OIDC identity uses signed access tokens and workspace membership from the trusted subject mapping", async () => {
  const issuer = "https://issuer.example.test";
  const audience = "urn:super-agent:integration";
  const authority = await generateKeyPair("ES256");
  const outsider = await generateKeyPair("ES256");
  const actor = { id: randomUUID(), tenantId: randomUUID(), workspaceId: randomUUID(), kind: "router" };
  const kid = "current";
  const identify = oidcIdentity({
    issuer, audience, jwks: { keys: [{ ...await exportJWK(authority.publicKey), kid }] },
    subjects: [{ sub: "routing-instance", actor }],
  });
  const sign = ({
    aud = audience, iss = issuer, sub = "routing-instance", typ = "at+jwt", exp = "120s", key = authority.privateKey,
  } = {}) => new SignJWT({ kind: "admin", workspaceId: randomUUID() })
    .setProtectedHeader({ alg: "ES256", kid, typ }).setIssuer(iss).setAudience(aud).setSubject(sub)
    .setIssuedAt().setExpirationTime(exp).sign(key);
  const authorize = async (token: Promise<string>) => identify({ authorization: "Bearer " + await token });
  assert.deepEqual(await authorize(sign()), actor);
  await assert.rejects(authorize(sign({ aud: "different-service" })), { status: 401 });
  await assert.rejects(authorize(sign({ iss: "https://other.example.test" })), { status: 401 });
  await assert.rejects(authorize(sign({ sub: "unmapped-instance" })), { status: 401 });
  await assert.rejects(authorize(sign({ typ: "JWT" })), { status: 401 });
  await assert.rejects(authorize(sign({ exp: "-60s" })), { status: 401 });
  await assert.rejects(authorize(sign({ key: outsider.privateKey })), { status: 401 });
});
