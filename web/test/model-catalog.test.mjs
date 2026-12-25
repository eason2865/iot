import assert from "node:assert/strict";
import test from "node:test";
import { useModelCatalog } from "../src/features/fleet/modelCatalog.ts";

test("concurrent catalog consumers share a page request and can retry a failed next page", async () => {
  const paths = [];
  let finish, fail;
  const catalog = useModelCatalog(path => {
    paths.push(path);
    return new Promise((resolve, reject) => { finish = resolve; fail = reject; });
  }, {read: () => [], write: assert.fail});
  const first = catalog.ensureModels();
  assert.equal(catalog.ensureModels(), first);
  finish({items:[{id:"alpha", version:2}], hasMore:true});
  await first;
  await catalog.ensureModels();
  assert.deepEqual(paths, ["/models"]);

  const next = catalog.loadMore();
  assert.equal(catalog.loadMore(), next);
  fail(new Error("connection lost"));
  await assert.rejects(next);
  assert.equal(catalog.models.value.length, 1);
  const retry = catalog.loadMore();
  finish({items:[{id:"alpha", version:1}], hasMore:false});
  await retry;
  await catalog.loadMore();
  assert.deepEqual(paths, ["/models", "/models?afterProduct=alpha&afterVersion=2", "/models?afterProduct=alpha&afterVersion=2"]);
  assert.deepEqual(catalog.models.value.map(m => m.version), [2, 1]);
});
