import assert from "node:assert/strict";
import test from "node:test";
import { useCursorPage } from "../src/features/fleet/cursorPage.ts";
import { useModelCatalog } from "../src/features/fleet/modelCatalog.ts";

test("a late filter result cannot replace a newer page or its cursor", async () => {
  const calls = [];
  const page = useCursorPage((path, { signal }) =>
    new Promise((resolve, reject) => calls.push({ path, signal, resolve, reject })), "/devices");
  const old = page.load(false, { site: "A" });
  const filter = { site: "B" };
  const latest = page.load(false, filter);
  filter.site = "C";
  assert.equal(calls[0].signal.aborted, true);
  calls[1].resolve({ items: ["B-1"], next: "key&2" });
  await latest;
  calls[0].resolve({ items: ["A-1"], next: "wrong" });
  await old;
  const failed = page.load(false, filter);
  calls[2].reject(Error("offline"));
  await assert.rejects(failed, /offline/);
  const more = page.load(true);
  await page.load(true);
  assert.equal(calls.length, 4);
  assert.equal(calls[3].path, "/devices?site=B&after=key%262");
  calls[3].resolve({ items: ["B-2"], next: "" });
  await more;
  await page.load(true);
  assert.deepEqual(page.items.value, ["B-1", "B-2"]);
  assert.equal(calls.length, 4);
});

test("model drafts are snapshotted before lookup and reuse the version until a conflict", async () => {
  let version = 1;
  const sent = [];
  let entries = [];
  const catalog = useModelCatalog(async (path, method, body) => {
    if (method !== "POST") return { items: [{ version }] };
    sent.push(body);
    if (sent.length === 1) throw Error("lost");
    if (sent.length === 2) throw Object.assign(Error("conflict"), { status: 409 });
  }, { read: () => entries, write: value => { entries = value; } });
  const draft = { id: "pump", metrics: [{ key: "speed" }] };
  const first = catalog.publish(draft);
  draft.metrics[0].key = "pressure";
  await assert.rejects(first, /lost/);
  assert.equal(sent[0].metrics[0].key, "speed");
  version = 2;
  draft.metrics[0].key = "speed";
  await assert.rejects(catalog.publish(draft), /conflict/);
  assert.deepEqual(sent[0], sent[1]);
  assert.equal(await catalog.publish(draft), 3);
});
