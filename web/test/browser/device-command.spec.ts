import { expect, test } from "@playwright/test";

for (const scenario of ["success", "retry", "reload", "leave", "cleanup", "read-only"] as const) {
  test(`opening the access profile during command submission: ${scenario}`, async ({ page }) => {
    let release!: () => void;
    const hold = new Promise<void>((resolve) => {
      release = resolve;
    });
    const keys: string[] = [];
    await page.route("**/console/api/**", async (route) => {
      const path = new URL(route.request().url()).pathname;
      const json = (body: unknown) => route.fulfill({ json: body });
      if (path.endsWith("/session"))
        return json({ user: "operator", deviceAccess: true, tenants: { t: { write: true } } });
      if (path.endsWith("/devices/d/commands") && route.request().method() === "POST") {
        expect(route.request().postDataJSON()).toEqual({ payload: {}, ttlSeconds: 45 });
        keys.push(route.request().headers()["idempotency-key"]);
        if (keys.length === 1) {
          await hold;
          if (scenario === "retry" || scenario === "reload") return route.fulfill({ status: 503, body: "服务暂不可用" });
        }
        return json({ id: "cmd-1" });
      }
      if (path.endsWith("/access")) return json({ protocol: "mqtt", productId: "sensor" });
      if (path.endsWith("/devices/d")) return json({ deviceId: "d", productId: "sensor" });
      if (path.endsWith("/commands/cmd-1"))
        return json({
          id: "cmd-1",
          deviceId: "d",
          status: "created",
          expiresAt: new Date(Date.now() + 45000).toISOString(),
        });
      return json({ items: [] });
    });
    await page.goto("./#/t/devices/d");
    await page.getByRole("button", { name: "下发命令", exact: true }).click();
    await page.getByLabel("下发有效期（秒）").fill("45");
    const send = page.getByRole("button", { name: "确认下发" });
    await send.click();
    await expect.poll(() => keys.length).toBe(1);
    await page.getByText("接入配置", { exact: true }).click();
    await expect(page.getByRole("heading", { name: "设备接入" })).toBeVisible();
    if (scenario === "leave") {
      await page.getByRole("navigation").getByRole("button", { name: "设备管理" }).click();
      await expect(page.getByRole("heading", { name: "设备管理" })).toBeVisible();
    }
    const response = page.waitForResponse(
      (r) => r.url().endsWith("/devices/d/commands") && r.request().method() === "POST",
    );
    if (scenario === "read-only") {
      await page.evaluate(() => {
        const write = Storage.prototype.setItem;
        Storage.prototype.setItem = function(key, value) {
          if (key.startsWith("command-requests:")) throw Error("write blocked");
          write.call(this, key, value);
        };
        Object.assign(window, { restoreStorage: () => { Storage.prototype.setItem = write; } });
      });
    }
    if (scenario === "cleanup" || scenario === "read-only") {
      await page.evaluate(() => {
        const remove = Storage.prototype.removeItem;
        Storage.prototype.removeItem = function(key) {
          if (key.startsWith("command-requests:")) throw Error("cleanup failed");
          remove.call(this, key);
        };
      });
    }
    release();
    await response;
    if (scenario === "leave") {
      await expect(page).toHaveURL(/#\/t\/devices$/);
      await page.goto("./#/t/devices/d");
      await expect(page.getByText(/提交已成功/)).toBeVisible();
      return;
    }
    if (scenario === "retry" || scenario === "reload") {
      await expect(page.getByRole("alert")).toHaveText("服务暂不可用");
      await expect(page.getByRole("button", { name: "设备命令" })).toBeEnabled();
      if (scenario === "reload") {
        await page.reload();
        await page.getByRole("button", { name: "下发命令", exact: true }).click();
        await page.getByLabel("下发有效期（秒）").fill("45");
      }
      await send.click();
      await expect.poll(() => keys.length).toBe(2);
      expect(keys[1]).toBe(keys[0]);
    }
    expect(keys[0]).toBeTruthy();
    await expect(page).toHaveURL(/#\/t\/commands\/cmd-1$/);
    if (scenario === "cleanup" || scenario === "read-only") {
      await expect(page.getByText(/操作已成功，但未能清除本地请求标识/)).toBeVisible();
      expect(keys).toHaveLength(1);
    }
    await expect(page.getByText(/剩余 \d+ 秒/)).toBeVisible();
    if (scenario === "cleanup" || scenario === "read-only") {
      await page.goto("./#/t/devices/d");
      if (scenario === "cleanup") await page.reload();
      await expect(page.getByText(/提交已成功/)).toBeVisible();
      await page.getByRole("button", { name: "下发命令", exact: true }).click();
      await page.getByLabel("下发有效期（秒）").fill("45");
      page.once("dialog", dialog => dialog.dismiss());
      await send.click();
      await expect(send).toBeEnabled();
      expect(keys).toHaveLength(1);
      if (scenario === "read-only") {
        page.once("dialog", dialog => dialog.accept());
        await send.click();
        await expect(page.getByText(/无法读取或保存请求标识/)).toBeVisible();
        expect(keys).toHaveLength(1);
        await page.evaluate(() => (window as Window & { restoreStorage?: () => void }).restoreStorage?.());
      }
      page.once("dialog", dialog => dialog.accept());
      await send.click();
      await expect.poll(() => keys.length).toBe(2);
      expect(keys[1]).not.toBe(keys[0]);
    }
  });
}

test("command submission preserves JSON literals and keys retries to the wire body", async ({
  page,
}) => {
  const sent: { body: string | null; key: string }[] = [];
  await page.route("**/console/api/**", async (route) => {
    const req = route.request();
    const path = new URL(req.url()).pathname;
    if (path.endsWith("/session"))
      return route.fulfill({ json: { user: "operator", tenants: { t: { write: true } } } });
    if (path.endsWith("/devices/d"))
      return route.fulfill({ json: { deviceId: "d", productId: "sensor" } });
    if (path.endsWith("/commands") && req.method() === "POST") {
      expect(req.headers()["content-type"]).toBe("application/json");
      sent.push({ body: req.postData(), key: req.headers()["idempotency-key"] });
      return route.fulfill({ status: 400, body: "重复字段" });
    }
    return route.fulfill({ json: { items: [] } });
  });
  await page.goto("./#/t/devices/d");
  await page.getByRole("button", { name: "下发命令", exact: true }).click();
  const editor = page.getByLabel("发给 d 的命令载荷");
  const submit = page.getByRole("button", { name: "确认下发" });
  await editor.fill('{}, "ttlSeconds":1');
  await submit.click();
  await expect(page.getByRole("alert")).toBeVisible();
  expect(sent).toHaveLength(0);
  const raw = '{\n "serial":9007199254740993, "k":1, "k":2\n}';
  for (const body of [raw, raw, raw.replace("993", "992"), raw.replace('"k":1', '"k":3')]) {
    await editor.fill(body);
    await submit.click();
    await expect(page.getByRole("alert")).toHaveText("重复字段");
    expect(sent.at(-1)?.body).toBe(`{"payload":${body},"ttlSeconds":300}`);
  }
  const keys = sent.map((s) => s.key);
  expect(keys[0]).toBeTruthy();
  expect(keys[0]).toBe(keys[1]);
  expect(new Set(keys).size).toBe(3);
});

test("command rows distinguish delivery failures, device failures and late results", async ({
  page,
}) => {
  const cases = [
    { status: "failed", label: "下发失败" },
    { status: "failed", result: { status: "failed" }, label: "设备执行失败" },
    { status: "expired", label: "下发已过期" },
    { status: "timeout", timeoutReason: "delivery_unknown", label: "投递结果未知" },
    { status: "timeout", timeoutReason: "ack_deadline_elapsed", label: "回执超时" },
    { status: "timeout", timeoutReason: "ack_deadline_elapsed", result: { status: "acked" }, label: "回执超时 · 迟到回执（执行成功）" },
    { status: "timeout", timeoutReason: "delivery_unknown", result: { status: "failed" }, label: "投递结果未知 · 迟到回执（执行失败）" },
  ];
  const items = cases.map(({ label, ...item }, id) => ({
    ...item,
    id: "cmd-" + id,
    deviceId: "d",
  }));
  await page.route("**/console/api/**", async (route) => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session"))
      return route.fulfill({ json: { user: "operator", tenants: { t: {} } } });
    if (path.endsWith("/cmd-3")) return route.fulfill({ json: items[3] });
    return route.fulfill({ json: { items } });
  });
  await page.goto("./#/t/commands");
  for (const [id, item] of cases.entries()) {
    await expect(
      page
        .getByRole("row")
        .filter({ hasText: "cmd-" + id })
        .locator(".pill"),
    ).toHaveText(item.label);
  }
  await page.getByRole("button", { name: "cmd-3" }).click();
  await expect(page.getByText(/未记录 MQTT 发布确认/)).toBeVisible();
});

test("command, ACK and raw telemetry display numeric literals without rounding", async ({ page }) => {
  const payload = '{"serial":9007199254740993,"nested":[-9007199254740995,1.234567890123456789,"9007199254740993"]}';
  const ack = '{"status":"acked","payload":{"counter":18446744073709551615}}';
  await page.route("**/console/api/**", (route) => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session"))
      return route.fulfill({ json: { user: "operator", tenants: { t: {} } } });
    if (path.endsWith("/commands/cmd-1"))
      return route.fulfill({
        contentType: "application/json",
        body: `{"id":"cmd-1","deviceId":"d","status":"acked","payload":${payload},"result":${ack}}`,
      });
    if (path.endsWith("/devices/d"))
      return route.fulfill({ json: { deviceId: "d", productId: "sensor" } });
    if (path.endsWith("/telemetry"))
      return route.fulfill({
        contentType: "application/json",
        body: `{"items":[{"msgId":"m","backfill":true,"type":"sample","ts":1700000000000,"payload":${payload}}]}`,
      });
    return route.fulfill({ json: { online: true } });
  });
  await page.goto("./#/t/commands/cmd-1");
  const blocks = page.locator("pre");
  await expect(blocks).toHaveCount(2);
  expect((await blocks.allTextContents()).map((s) => s.replace(/\s/g, ""))).toEqual([payload, ack]);
  await page.getByRole("button", { name: "d", exact: true }).click();
  const row = page.getByRole("row").filter({ hasText: "sample" });
  await expect(row).toContainText("历史补传");
  await expect(row.locator("code")).toHaveText(payload);
  await expect(row.getByRole("cell").first()).toContainText("2023");
});

test("switching lists preserves an outstanding device status refresh", async ({ page }) => {
  const pending = Promise.withResolvers<void>();
  let reads = 0;
  await page.route("**/console/api/**", async route => {
    const path = new URL(route.request().url()).pathname;
    const json = (json: unknown) => route.fulfill({ json });
    if (path.endsWith("/session")) return json({user:"operator", tenants:{t:{}}});
    if (path.endsWith("/devices/d")) return json({deviceId:"d",productId:"meter"});
    if (path.endsWith("/status")) {
      if (++reads === 2) await pending.promise;
      return json({online:reads === 1});
    }
    return json({items:[]});
  });
  await page.goto("./#/t/devices/d");
  await expect(page.getByText("在线", {exact:true})).toBeVisible();
  await page.getByRole("button",{name:"刷新",exact:true}).click();
  try {
    await expect.poll(() => reads).toBe(2);
    await page.getByRole("button",{name:"设备命令"}).click();
  } finally { pending.resolve(); }
  await expect(page.getByText("离线",{exact:true})).toBeVisible();
  expect(reads).toBe(2);
});

test("after a lost response, the same operator can look up the original request without resubmitting", async ({ page }) => {
  const posts: string[] = [], lookups: string[] = [];
  let user = "operator";
  await page.route("**/console/api/**", async route => {
    const r = route.request();
    const path = new URL(r.url()).pathname;
    const json = (body: unknown) => route.fulfill({ json: body });
    if (path.endsWith("/session")) return json({ user, tenants: { t: { write: true } } });
    if (path.endsWith("/devices/d")) return json({ deviceId: "d", productId: "sensor" });
    if (path.endsWith("/devices/d/commands") && r.method() === "POST") {
      posts.push(r.headers()["idempotency-key"]);
      return route.abort("connectionreset");
    }
    if (path.endsWith("/devices/d/command-request")) {
      expect(r.method()).toBe("GET");
      lookups.push(r.headers()["idempotency-key"]);
      if (lookups.length === 1) return route.fulfill({ status: 404 });
      return json({ id: "created" });
    }
    if (path.endsWith("/commands/created")) return json({ id: "created", deviceId: "d", status: "sent" });
    return json({ items: [] });
  });
  await page.goto("./#/t/devices/d");
  await page.getByRole("button", { name: "下发命令", exact: true }).click();
  await page.getByLabel("发给 d 的命令载荷").fill('{"mode":"private-value"}');
  await page.getByRole("button", { name: "确认下发" }).click();
  const check = page.getByRole("button", { name: "查询下发结果" });
  await expect(check).toBeVisible();
  expect(await page.evaluate(() => JSON.stringify(sessionStorage))).not.toContain("private-value");
  user = "other";
  await page.reload();
  await expect(page.getByRole("button", { name: "下发命令", exact: true })).toBeVisible();
  await expect(check).toHaveCount(0);
  user = "operator";
  await page.reload();
  await check.click();
  await expect(page.getByRole("alert")).toContainText("暂未查到命令");
  await check.click();
  await expect(page).toHaveURL(/#\/t\/commands\/created$/);
  expect(posts).toHaveLength(1);
  expect(posts[0]).toBeTruthy();
  expect(lookups).toEqual([posts[0], posts[0]]);
  await page.goto("./#/t/devices/d");
  await expect(page.getByRole("button", { name: "下发命令", exact: true })).toBeVisible();
  await expect(check).toHaveCount(0);
});

test("changing an unconfirmed command requires confirmation even after reload", async ({ page }) => {
  const keys: string[] = [];
  await page.route("**/console/api/**", async route => {
    const req = route.request();
    const path = new URL(req.url()).pathname;
    if (path.endsWith("/session"))
      return route.fulfill({ json: { user: "operator", tenants: { t: { write: true } } } });
    if (path.endsWith("/devices/d"))
      return route.fulfill({ json: { deviceId: "d", productId: "sensor" } });
    if (path.endsWith("/devices/d/commands") && req.method() === "POST") {
      keys.push(req.headers()["idempotency-key"]);
      return route.abort("connectionreset");
    }
    return route.fulfill({ json: { items: [] } });
  });
  const open = page.getByRole("button", { name: "下发命令", exact: true });
  const editor = page.getByLabel("发给 d 的命令载荷");
  const submit = page.getByRole("button", { name: "确认下发" });
  const pending = page.getByRole("button", { name: "查询下发结果" });
  const raw = '{"mode":1}';
  await page.goto("./#/t/devices/d");
  await open.click();
  await editor.fill(raw);
  await submit.click();
  await expect(pending).toHaveCount(1);
  await page.reload();
  await open.click();

  const warnings: string[] = [];
  let approve = false;
  page.on("dialog", dialog => {
    warnings.push(dialog.message());
    return approve ? dialog.accept() : dialog.dismiss();
  });
  await editor.fill('{"mode": 1}');
  await submit.click();
  await expect(submit).toBeEnabled();
  expect(warnings).toEqual([expect.stringContaining("重复执行")]);
  expect(keys).toHaveLength(1);
  await expect(pending).toHaveCount(1);

  await editor.fill(raw);
  await submit.click();
  await expect.poll(() => keys.length).toBe(2);
  expect(keys[1]).toBe(keys[0]);
  expect(warnings).toHaveLength(1);

  approve = true;
  await page.getByLabel("下发有效期（秒）").fill("45");
  await submit.click();
  await expect(pending).toHaveCount(2);
  expect(warnings).toHaveLength(2);
  expect(keys[2]).toBeTruthy();
  expect(keys[2]).not.toBe(keys[0]);

  await page.clock.setFixedTime(new Date(Date.now() + 25 * 3600_000));
  approve = false;
  await submit.click();
  await expect(submit).toBeEnabled();
  expect(warnings.at(-1)).toContain("24 小时");
  expect(keys).toHaveLength(3);
  approve = true;
  await submit.click();
  await expect.poll(() => keys.length).toBe(4);
  expect(keys[3]).toBe(keys[2]);
  await page.getByRole("button", {name:"已核对，清除标识"}).last().click();
  await expect(pending).toHaveCount(1);
});
