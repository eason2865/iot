import assert from "node:assert/strict";
import test from "node:test";
import { createConsoleRequest } from "../src/request.ts";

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
