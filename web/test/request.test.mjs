import assert from "node:assert/strict";
import test from "node:test";
import { createConsoleRequest, formatPayload } from "../src/request.ts";

test("lossless reads preserve numeric tokens without changing ordinary API types", async (t) => {
  const payload = '{"values":[0,-0,1.2300,1e+120,9007199254740993,"9007199254740993"]}';
  t.mock.method(globalThis, "fetch", async () =>
    new Response(`{"ts":1700000000000,"value":1.25,"payload":${payload}}`),
  );
  const request = createConsoleRequest({ value: { user: "operator" } });
  const sample = await request("/sample", { lossless: true });
  assert.equal(sample.ts, 1700000000000);
  assert.equal(formatPayload(sample.payload), payload);
  assert.equal((await request("/ordinary")).value, 1.25);
});

test("expired CSV import sends the original bytes and clears the active session", async (t) => {
  const session = { value: { user: "operator" } };
  const csv = "deviceId,productId,siteId,secret\nvehicle,fleet-terminal,s1,example\n";
  t.mock.method(globalThis, "fetch", async (url, init) => {
    assert.equal(url, "/console/api/tenants/t/fleet/devices/import");
    assert.equal(init.method, "POST");
    assert.equal(init.headers["Content-Type"], "text/csv");
    assert.equal(init.headers["X-Console-Request"], "1");
    assert.equal(await init.body.text(), csv);
    return Response.json({ error: "请登录" }, { status: 401 });
  });
  const request = createConsoleRequest(session);
  await assert.rejects(request("/tenants/t/fleet/devices/import", "POST", new Blob([csv], {type: "text/csv"})), /请登录/);
  assert.equal(session.value, undefined);
});

test("an old request cannot expire a new session", async (t) => {
  const session = { value: { user: "first" } };
  t.mock.method(globalThis, "fetch", async () => {
    session.value = { user: "second" };
    return new Response("请登录", { status: 401 });
  });
  await assert.rejects(createConsoleRequest(session)("/tenants/t/devices"), /请登录/);
  assert.equal(session.value.user, "second");
});

test("a cancelled session read cannot apply a late 401", async (t) => {
  const session = { value: { user: "operator" } };
  const controller = new AbortController();
  t.mock.method(globalThis, "fetch", async () => {
    controller.abort();
    return new Response("请登录", { status: 401 });
  });
  await assert.rejects(createConsoleRequest(session)("/session", { signal: controller.signal }), /请登录/);
  assert.equal(session.value.user, "operator");
});
