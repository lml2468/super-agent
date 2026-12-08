import assert from "node:assert/strict";
import { test } from "node:test";
import { Temporal } from "@js-temporal/polyfill";
import { latestDaily, nextDaily } from "../../apps/control/src/modules/schedules/calendar.ts";

test("daily schedules skip nonexistent local times and choose the first repeated wall time", () => {
  const zone = "America/New_York";
  assert.equal(nextDaily(Temporal.Instant.from("2026-03-08T00:00Z"), { zone, localTime: "02:30" }).toString(), "2026-03-09T06:30:00Z");
  const fall = { zone, localTime: "01:30" };
  assert.equal(nextDaily(Temporal.Instant.from("2026-11-01T00:00Z"), fall).toString(), "2026-11-01T05:30:00Z");
  assert.equal(nextDaily(Temporal.Instant.from("2026-11-01T05:30Z"), fall).toString(), "2026-11-02T06:30:00Z");
  assert.equal(latestDaily(Temporal.Instant.from("2026-11-01T06:35Z"), fall).toString(), "2026-11-01T05:30:00Z");
});
