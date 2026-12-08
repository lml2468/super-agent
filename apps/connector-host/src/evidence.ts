import { createHash } from "node:crypto";
import { readFile, readdir } from "node:fs/promises";
import { join } from "node:path";
import { z } from "zod";
import { uuidSchema } from "../../../packages/connector-sdk/src/events.ts";
import type { ExecutorIdentity, Publication } from "../../../packages/internal-protocol/src/effects.ts";
import { appendImmutable } from "../../../packages/runtime-files/src/append.ts";
import { canonicalJson, hashJson } from "../../../packages/internal-protocol/src/digest.ts";

const sha = z.string().regex(/^[a-f0-9]{64}$/);
const entrySchema = z.strictObject({
  ...{ tenantId: uuidSchema, workspaceId: uuidSchema, connectorId: uuidSchema },
  actionId: uuidSchema, executionId: uuidSchema, operationKey: sha, capability: z.string().min(1).max(127), version: z.number().int(),
  targetDigest: sha, documentDigest: sha,
});
const sealSchema = z.strictObject({ entry: entrySchema, checksum: sha });
const digest = (input: string) => createHash("sha256").update(input).digest("hex");
const scopeKey = (identity: ExecutorIdentity) =>
  [identity.tenantId, identity.workspaceId].map((key) => uuidSchema.parse(key)).join("-");

export class FileEffectEvidence {
  readonly #root: string;

  constructor(root: string) {
    this.#root = root;
  }

  async preserve(identity: ExecutorIdentity, publication: Publication) {
    const { connectorId, target, version, capability } = publication.capability;
    if (connectorId !== identity.connectorId) throw new Error("Publication belongs to another connector");
    const entry = entrySchema.parse({
      tenantId: identity.tenantId, workspaceId: identity.workspaceId, connectorId, actionId: publication.actionId,
      executionId: publication.executionId, operationKey: publication.operationKey, capability, version, targetDigest: digest(target),
      documentDigest: hashJson(publication.document).toString("hex"),
    });
    const key = entry.operationKey + ".json";
    await appendImmutable(this.#root, scopeKey(identity), key, canonicalJson({ entry, checksum: hashJson(entry).toString("hex") }));
  }

  async records(identity: ExecutorIdentity) {
    const directory = join(this.#root, scopeKey(identity));
    const names = (await readdir(directory)).filter((name) => !name.startsWith(".stage-")).sort();
    const entries = await Promise.all(names.map(async (name) => {
      const { entry, checksum } = sealSchema.parse(JSON.parse(await readFile(join(directory, name), "utf8")));
      if (checksum !== hashJson(entry).toString("hex") || name !== entry.operationKey + ".json" || scopeKey(entry) !== scopeKey(identity)) {
        throw new Error("External execution evidence does not match its scope or digest");
      }
      return entry;
    }));
    return entries.filter((entry) => entry.connectorId === identity.connectorId);
  }
}
