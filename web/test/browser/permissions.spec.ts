import { expect, test } from "@playwright/test";

test("role assignment keeps inherited reads separate from direct permissions", async ({ page }) => {
  const roles: { name: string; permissions: string[]; revision: number }[] = [];
  await page.route("**/console/api/**", route => {
    const request = route.request();
    const path = new URL(request.url()).pathname;
    if (path.endsWith("/session"))
      return route.fulfill({ json: { user: "admin", manageUsers: true, tenants: { factory: {} } } });
    if (path.endsWith("/roles")) {
      roles.push({ ...request.postDataJSON(), revision: 8 });
      return route.fulfill({ status: 201, json: {} });
    }
    if (request.method() === "PUT") return route.fulfill({ json: {} });
    return route.fulfill({ json: {
      items: [{ username: "staff", revision: 2, email: "staff@example.org", tenants: { factory: {} } }],
      tenants: ["factory"], roles, diagnosable: {}, alertsAvailable: false,
    } });
  });
  await page.goto("./#/factory/people");
  await page.getByRole("button", { name: "新增角色" }).click();
  const dialog = page.getByRole("dialog");
  const save = dialog.getByRole("button", { name: "保存", exact: true });
  await dialog.getByLabel("角色名称").fill("dispatch");
  await dialog.getByLabel("下发命令", { exact: true }).check();
  for (const label of ["设备管理", "命令中心"]) {
    const read = dialog.getByLabel(label, { exact: true });
    await expect(read).toBeChecked();
    await expect(read).toBeDisabled();
  }
  await save.click();
  await expect(page.getByText("dispatch", { exact: true })).toBeVisible();
  expect(roles).toEqual([{ name: "dispatch", revision: 8, permissions: ["command:send"] }]);
  await page.getByRole("button", { name: "编辑授权" }).click();
  await expect(dialog.getByLabel("邮箱", { exact: true })).toHaveValue("staff@example.org");
  await dialog.getByRole("button", { name: "精细授权" }).click();
  await dialog.getByLabel("dispatch").check();
  await expect(dialog.getByLabel("下发命令", { exact: true })).toBeDisabled();
  await dialog.getByLabel("确认告警", { exact: true }).check();
  await dialog.getByRole("button", { name: "快捷授权" }).click();
  await dialog.getByRole("button", { name: "精细授权" }).click();
  await expect(dialog.getByLabel("确认告警", { exact: true })).toBeChecked();
  await page.setViewportSize({ width: 375, height: 812 });
  await expect(dialog).toBeVisible();
  expect(await dialog.evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true);
  const sent = page.waitForRequest(r => r.method() === "PUT" && r.url().endsWith("/accounts/staff"));
  await save.click();
  const body = (await sent).postDataJSON();
  expect(body.email).toBe("staff@example.org");
  expect(body.roleRevisions).toEqual({ dispatch: 8 });
  expect(body.access.tenants.factory).toEqual({
    roles: ["dispatch"], permissions: ["alarm:confirm"], write: false, diagnose: false,
  });
});

test("tenant allowlists control menus, deep links and individual actions", async ({ page }) => {
  const reads: string[] = [];
  const rule = { id: "1", productId: "meter", modelVersion: 1, metric: "offline", durationSeconds: 5 };
  await page.route("**/console/api/**", route => {
    const path = new URL(route.request().url()).pathname;
    const json = (body: unknown) => route.fulfill({ json: body });
    if (path.endsWith("/session"))
      return json({ user: "staff", fleet: true, tenants: {
        factory: { roles: ["dispatch"], permissions: ["command:send"] },
        field: { permissions: ["alarm:confirm"] },
      } });
    reads.push(path);
    if (path.endsWith("/devices/d")) return json({ deviceId: "d", productId: "sensor" });
    if (path.endsWith("/models")) return json({ items: [{ id: "meter", label: "电表", version: 1, metricLabels: {} }] });
    if (path.endsWith("/models/meter/versions/1")) return json({ id: "meter", version: 1, metrics: [] });
    if (path.endsWith("/alarms")) return json({ items: [{ id: "11", deviceId: "meter", rule, openedAt: new Date().toISOString() }] });
    return json({ items: [] });
  });
  await page.goto("./#/factory/devices");
  const nav = page.getByRole("navigation");
  await expect(nav.getByText("命令中心")).toBeVisible();
  await expect(nav.getByText("设备工作台")).toHaveCount(0);
  await expect(page.getByRole("button", { name: "注册设备" })).toHaveCount(0);
  await page.goto("./#/factory/devices/d");
  await expect(page.getByRole("button", { name: "下发命令", exact: true })).toBeVisible();
  await page.goto("./#/factory/fleet");
  await expect(page.getByRole("alert")).toContainText("缺少访问权限");
  expect(reads.some(path => path.endsWith("/fleet/devices"))).toBe(false);
  await page.getByRole("combobox", { name: "当前租户" }).click();
  await page.getByRole("option", { name: "field" }).click();
  await expect(page).toHaveURL(/#\/field\/fleet$/);
  await expect(nav.getByText("命令中心")).toHaveCount(0);
  await expect(nav.getByText("设备管理")).toHaveCount(0);
  await page.getByRole("button", { name: "设备告警" }).click();
  await page.getByRole("button", { name: "设备离线 · #11" }).click();
  await expect(page.getByRole("button", { name: "确认告警" })).toBeVisible();
  await expect(page.getByRole("button", { name: /添加规则|替换规则|分析告警/ })).toHaveCount(0);
  await page.goto("./#/field/fleet?tab=ota");
  await expect(page.getByRole("alert")).toContainText("缺少访问权限");
  expect(reads.some(path => path.includes("/ota/"))).toBe(false);
});

test("a pause-only operator cannot resume or cancel from an OTA deep link", async ({ page }) => {
  let paused = false;
  await page.route("**/console/api/**", route => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session"))
      return route.fulfill({ json: { user: "operator", fleet: true, tenants: { field: { permissions: ["ota:pause"] } } } });
    if (path.endsWith("/control")) {
      expect(route.request().postDataJSON()).toEqual({ action: "pause", revision: 1 });
      paused = true;
      return route.fulfill({ status: 204 });
    }
    expect(path).toMatch(/\/ota\/jobs\/demo$/);
    return route.fulfill({ json: { rollout: {
      id: "demo", product: "meter", version: "2", batch: 1,
      status: paused ? "paused" : "running", revision: paused ? 2 : 1,
    }, targets: [] } });
  });
  await page.goto("./#/field/fleet/ota/jobs/demo");
  const pause = page.getByRole("button", { name: "暂停发布" });
  const forbidden = page.getByRole("button", { name: /取消未领取任务|继续发布/ });
  await expect(pause).toBeVisible();
  await expect(forbidden).toHaveCount(0);
  page.once("dialog", dialog => dialog.accept());
  await pause.click();
  await expect(page.getByRole("heading", { name: /已暂停/ })).toBeVisible();
  await expect(pause).toHaveCount(0);
  await expect(forbidden).toHaveCount(0);
});
