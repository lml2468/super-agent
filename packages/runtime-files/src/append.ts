import { randomUUID } from "node:crypto";
import { link, mkdir, open, readFile, unlink } from "node:fs/promises";
import { join } from "node:path";

async function syncDirectory(path: string) {
  const fd = await open(path, "r");
  try { await fd.sync(); } finally { await fd.close(); }
}

export async function appendImmutable(root: string, subdirectory: string, key: string, text: string) {
  const directory = join(root, subdirectory);
  await mkdir(directory, { recursive: true, mode: 0o700 });
  const target = join(directory, key);
  const staged = join(directory, ".stage-" + randomUUID());
  const fd = await open(staged, "wx", 0o600);
  try {
    try {
      await fd.writeFile(text, "utf8");
      await fd.sync();
    } finally {
      await fd.close();
    }
    try {
      await link(staged, target);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
      if (await readFile(target, "utf8") !== text) throw new Error("Independent record digest conflict");
    }
    await syncDirectory(directory);
    await syncDirectory(root);
  } finally {
    await unlink(staged);
  }
}
