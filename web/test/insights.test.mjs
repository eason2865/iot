import test from "node:test";
import assert from "node:assert/strict";
import { slotLabel, slotTime } from "../src/features/fleet/insights.ts";

test("a repeated California hour has distinct labels and the day ends after 25 hours", () => {
  const run = {start:"2026-11-01T00:00:00-07:00", profile:{intervalMinutes:60,timeZone:"America/Los_Angeles"}};
  assert.equal(slotLabel(1, run), "01:00 GMT-7");
  assert.equal(slotLabel(2, run), "01:00 GMT-8");
  assert.equal(new Date(slotTime(run, 25)).toISOString(), "2026-11-02T08:00:00.000Z");
});
