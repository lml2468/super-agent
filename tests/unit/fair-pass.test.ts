import assert from "node:assert/strict";
import { test } from "node:test";
import { fairPass } from "../../apps/control/src/platform/fair-pass.ts";

test("a hot workspace has a bounded batch before sparse scopes continue", async () => {
  const seen: string[] = [];
  const todo = new Map([["hot", 12], ["empty", 0], ["quiet", 1]]);
  const progressed = await fairPass([...todo.keys()], async (scope) => {
    const pending = todo.get(scope) ?? 0;
    if (pending === 0) return false;
    todo.set(scope, pending - 1);
    seen.push(scope);
    return true;
  }, new AbortController().signal);
  assert.equal(progressed, true);
  assert.deepEqual(seen, [...Array(8).fill("hot"), "quiet"]);
  assert.equal(todo.get("hot"), 4);
});
