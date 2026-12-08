import { createHash, randomUUID } from "node:crypto";
import { link, mkdir, open, readFile, unlink } from "node:fs/promises";
import { join } from "node:path";
import { uuidSchema } from "../../../../../packages/connector-sdk/src/events.ts";
import type { Scope } from "../../../../../packages/internal-protocol/src/identity.ts";

export function sha256(bytes: Uint8Array) {
  return createHash("sha256").update(bytes).digest();
}

function fileError(error: unknown, code: string) {
  return typeof error === "object" && error !== null && "code" in error && error.code === code;
}

export class LocalArtifacts {
  readonly #root: string;

  constructor(root: string) {
    this.#root = root;
  }

  #directory(scope: Scope) {
    return join(this.#root, uuidSchema.parse(scope.tenantId) + "-" + uuidSchema.parse(scope.workspaceId));
  }

  async put(scope: Scope, id: string, content: Uint8Array, digest: Buffer) {
    const dir = this.#directory(scope);
    await mkdir(dir, { recursive: true, mode: 0o700 });
    const target = join(dir, uuidSchema.parse(id));
    const stage = join(dir, ".upload-" + randomUUID());
    try {
      const file = await open(stage, "wx", 0o600);
      try {
        await file.writeFile(content);
        await file.sync();
      } finally {
        await file.close();
      }
      try {
        await link(stage, target);
      } catch (error) {
        if (!fileError(error, "EEXIST")) throw error;
      }
      if (!sha256(await readFile(target)).equals(digest)) throw new Error("Stored artifact checksum mismatch");
      for (const path of [dir, this.#root]) {
        const parent = await open(path, "r");
        try { await parent.sync(); } finally { await parent.close(); }
      }
    } finally {
      try { await unlink(stage); } catch (error) { if (!fileError(error, "ENOENT")) throw error; }
    }
  }

  async get(scope: Scope, id: string) {
    return readFile(join(this.#directory(scope), uuidSchema.parse(id)));
  }

  async remove(scope: Scope, id: string) {
    try {
      await unlink(join(this.#directory(scope), uuidSchema.parse(id)));
    } catch (error) {
      if (!fileError(error, "ENOENT")) throw error;
    }
  }
}
