import { readFile, readdir } from "node:fs/promises";
import { join } from "node:path";
import { z } from "zod";
import { uuidSchema } from "../../../../../packages/connector-sdk/src/events.ts";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";
import { canonicalJson } from "../digest.ts";
import { appendImmutable } from "../../../../../packages/runtime-files/src/append.ts";

export const restrictionSchema = z.strictObject({
  tenantId: uuidSchema,
  workspaceId: uuidSchema,
  commandId: uuidSchema,
  kind: z.enum(["connector_disconnected", "schedule_stopped", "effect_revoked", "preference_forgotten", "ticket_stopped"]),
  subjectId: uuidSchema,
  objectKey: z.string().max(127),
  revision: z.string().regex(/^[1-9][0-9]{0,19}$/),
  acceptedAt: z.string().regex(/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{6}$/),
});
export type Restriction = z.infer<typeof restrictionSchema>;

export class FileRestrictionJournal {
  readonly #root: string;

  constructor(root: string) {
    this.#root = root;
  }

  #scopeKey(scope: Scope) {
    return uuidSchema.parse(scope.tenantId) + "-" + uuidSchema.parse(scope.workspaceId);
  }

  async preserve(input: Restriction): Promise<void> {
    const record = restrictionSchema.parse(input);
    await appendImmutable(this.#root, this.#scopeKey(record), record.commandId + ".json", canonicalJson(record));
  }

  async records(scope: Scope): Promise<Restriction[]> {
    const directory = join(this.#root, this.#scopeKey(scope));
    const names = (await readdir(directory)).filter((name) => !name.startsWith(".stage-"));
    const records = [];
    for (const name of names) {
      const record = restrictionSchema.parse(JSON.parse(await readFile(join(directory, name), "utf8")));
      if (record.tenantId !== scope.tenantId || record.workspaceId !== scope.workspaceId
          || name !== record.commandId + ".json") throw new Error("Recovery record scope mismatch");
      records.push(record);
    }
    return records.sort((a, b) => a.acceptedAt.localeCompare(b.acceptedAt) || a.commandId.localeCompare(b.commandId));
  }
}
