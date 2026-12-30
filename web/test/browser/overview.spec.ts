import { expect, test } from "@playwright/test";

const snapshot = (deviceCount: number) => ({
  deviceCount, commandCount: 10, unsuccessfulCommands: 0,
  hourlyTelemetry: Array(24).fill(1), windowStart: "2026-01-10T00:00:00Z",
});

test("overview panels render independently and keep the current tenant's data while refreshing", async ({ page }) => {
  const monitoring = Promise.withResolvers<void>();
  const refresh = Promise.withResolvers<void>();
  let summaries = 0, commands = 0;
  await page.route("**/console/api/**", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session"))
      return route.fulfill({ json: { user: "reader", tenants: { demo: {} }, platformAlerts: true } });
    if (path.endsWith("/monitoring")) {
      await monitoring.promise;
      return route.fulfill({ status: 503, body: "monitor offline" });
    }
    if (path.endsWith("/overview")) {
      if (++summaries === 2) await refresh.promise;
      return route.fulfill({ json: snapshot(40 + summaries) });
    }
    if (path.endsWith("/commands"))
      return route.fulfill({ json: { items: [{ id: "cmd-" + ++commands, deviceId: "d", status: "sent" }] } });
    throw Error(path);
  });
  await page.goto("./#/demo/overview");
  const devices = page.locator(".score-value").first();
  await expect(devices).toHaveText("41");
  await expect(page.getByText("cmd-1")).toBeVisible();
  await expect(page.locator(".monitor-panel")).toContainText("正在读取");
  monitoring.resolve();
  await expect(page.getByText("monitor offline")).toBeVisible();
  await page.getByRole("button", { name: "刷新", exact: true }).click();
  await expect(page.getByText("cmd-2")).toBeVisible();
  await expect(devices).toHaveText("41");
  refresh.resolve();
  await expect(devices).toHaveText("42");
});

test("switching tenants clears the previous snapshot and isolates summary errors from recent commands", async ({ page }) => {
  const field = Promise.withResolvers<void>();
  await page.route("**/console/api/**", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session"))
      return route.fulfill({ json: { user: "reader", tenants: { demo: {}, field: {} } } });
    if (path.endsWith("/demo/overview")) return route.fulfill({ json: snapshot(71) });
    if (path.endsWith("/field/overview")) {
      await field.promise;
      return route.fulfill({ status: 503, body: "summary offline" });
    }
    if (path.endsWith("/commands"))
      return route.fulfill({ json: { items: [{ id: path.split("/").at(-2) + "-cmd", deviceId: "d", status: "acked" }] } });
    throw Error(path);
  });
  await page.goto("./#/demo/overview");
  await expect(page.locator(".score-value").first()).toHaveText("71");
  await expect(page.getByText("demo-cmd")).toBeVisible();
  await page.evaluate(() => { location.hash = "/field/overview"; });
  await expect(page.getByText("field-cmd")).toBeVisible();
  await expect(page.locator(".score-value")).toHaveCount(0);
  await expect(page.getByText("demo-cmd")).toHaveCount(0);
  field.resolve();
  await expect(page.getByRole("alert")).toHaveText("summary offline");
  await expect(page.getByText("field-cmd")).toBeVisible();
});
