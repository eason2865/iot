import { expect, test, type Page } from "@playwright/test";

const deviceId = "meter-" + "a".repeat(56);
const device = { deviceId, productId: "sensor", modelVersion: 1, lifecycle: "active", createdAt: new Date().toISOString() };
const metric = { key: "temp", label: "温度", unit: "°C", min: 0, max: 100 };

async function fitsScreen(page: Page) {
  await expect.poll(() => page.evaluate(() => {
    const containers = document.querySelectorAll("html, main, header, dialog[open], .grid, .filterbar, .record-table, .score");
    return Array.from(containers).filter(el => el.clientWidth && el.scrollWidth > el.clientWidth + 1)
      .map(el => el.className || el.tagName);
  })).toEqual([]);
}

test.use({ viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true });

test.beforeEach(async ({ page }) => {
  await page.route("**/console/api/**", route => {
    const url = new URL(route.request().url());
    const path = url.pathname;
    const json = (body: unknown) => route.fulfill({ json: body });
    if (path.endsWith("/session")) return json({
      user: "operator", fleet: true, deviceAccess: true, platformAlerts: false,
      tenants: { demo: { registerDevices: true, write: true }, field: {} },
    });
    if (path.endsWith("/overview")) return json({
      deviceCount: 10000, commandCount: 1728000, unsuccessfulCommands: 0,
      hourlyTelemetry: Array(24).fill(600000), windowStart: device.createdAt,
    });
    if (path.endsWith("/commands")) return json({ items: [{ id: "cmd-1", deviceId, status: "acked" }] });
    if (path.endsWith("/devices")) return json({ items: [device, { ...device, deviceId: "meter-2" }] });
    if (path.endsWith("/devices/" + deviceId)) return json(device);
    if (path.endsWith("/status")) return json({ online: true, lastSeenAt: device.createdAt });
    if (path.endsWith("/telemetry")) return json({ items: [{ ts: device.createdAt, msgId: "m", type: "sensor", payload: { deviceId } }] });
    if (path.endsWith("/models")) return json({ items: [] });
    if (path.endsWith("/versions/1")) return json({ id: "sensor", label: "传感器", version: 1, metrics: [metric] });
    if (path.endsWith("/access")) return json({ protocol: "mqtt", productId: "sensor" });
    if (path.endsWith("/shadow")) return json({ version: 1, desired: {}, reported: {} });
    if (path.endsWith("/insights/temp")) return json({ profile: { revision: 0 }, recent: [] });
    if (path.endsWith("/history")) return json({
      metric, bucketMs: 360000, points: [{ at: url.searchParams.get("from"), samples: 1, value: 23 }],
    });
    throw Error("Unexpected route " + path);
  });
});

test("navigation overlays the current page and preserves account and tenant actions", async ({ page }) => {
  await page.goto("./#/demo/overview");
  await expect(page.getByText("cmd-1")).toBeVisible();
  await page.evaluate(() => window.scrollTo(0, document.body.scrollHeight));
  const menu = page.getByRole("button", { name: "导航菜单" });
  const drawer = page.getByRole("dialog");
  await expect(menu).toBeInViewport();
  const before = await page.evaluate(() => window.scrollY);
  // Tap the already visible sticky control without Playwright scrolling it into view first.
  const button = (await menu.boundingBox())!;
  await page.touchscreen.tap(button.x + button.width / 2, button.y + button.height / 2);
  await expect(drawer.getByRole("button", { name: "退出" })).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(drawer).toBeHidden();
  expect(await page.evaluate(() => window.scrollY)).toBe(before);
  await menu.tap();
  await page.touchscreen.tap(384, 320);
  await expect(drawer).toBeHidden();
  await menu.tap();
  await drawer.getByRole("button", { name: "设备管理" }).tap();
  await expect(drawer).toBeHidden();
  await expect(page.getByRole("heading", { name: "设备管理" })).toBeInViewport();
  await menu.tap();
  await drawer.getByRole("combobox").tap();
  await drawer.getByRole("option", { name: "field" }).tap();
  await expect(page).toHaveURL(/#\/field\/overview$/);
  await expect(drawer).toBeHidden();
  await expect(page.locator("main > header")).toContainText("field");
});

test("small phone registration, record details and command drafts survive rotation", async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 568 });
  await page.goto("./#/demo/devices");
  await page.getByRole("button", { name: "注册设备" }).tap();
  await expect(page.getByRole("button", { name: "确认注册" })).toBeInViewport();
  await fitsScreen(page);
  await page.getByRole("button", { name: "取消" }).tap();
  await page.getByRole("button", { name: deviceId }).tap();
  await page.getByRole("button", { name: "下发命令", exact: true }).tap();
  const draft = page.locator(".compose textarea");
  await draft.fill('{"interval":30}');
  await fitsScreen(page);
  await page.setViewportSize({ width: 844, height: 390 });
  await expect(draft).toHaveValue('{"interval":30}');
  await page.getByRole("button", { name: "导航菜单" }).tap();
  await expect(page.getByRole("dialog")).toBeVisible();
  await fitsScreen(page);
  await page.setViewportSize({ width: 1024, height: 768 });
  await expect(page.getByRole("complementary")).toBeVisible();
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await expect(draft).toHaveValue('{"interval":30}');
});

test("workspace selection reveals the detail and keeps history readable on small screens", async ({ page }) => {
  await page.goto("./#/demo/fleet");
  await expect(page.locator(".fleet-tabs button")).toHaveCount(6);
  await page.getByRole("button", { name: deviceId }).tap();
  await expect(page.getByRole("heading", { name: deviceId })).toBeInViewport();
  const chart = page.getByRole("img", { name: /测点历史曲线/ });
  await expect(chart).toBeVisible();
  await expect.poll(() => chart.evaluate(el => el.getBoundingClientRect().height)).toBeGreaterThan(150);
  await page.getByText("查看数值").tap();
  await expect(page.getByRole("cell", { name: "23", exact: true })).toBeVisible();
  await fitsScreen(page);
});

test("translated device records adapt across phone, tablet and desktop widths", async ({ page }) => {
  await page.addInitScript(() => localStorage.setItem("iot.console.language", "en"));
  await page.goto("./#/demo/devices");
  await expect(page.getByRole("button", { name: deviceId })).toBeVisible();
  const rows = page.locator("tbody tr");
  const first = rows.first().locator("td").first();
  for (const width of [390, 768, 960, 961, 1024, 1366, 1920, 320]) {
    await page.setViewportSize({ width, height: 900 });
    await fitsScreen(page);
    await expect(rows).toHaveCount(2);
    if (width <= 960) {
      await expect(first).toHaveAttribute("data-label", "Device ID");
      await expect(rows.first()).toHaveCSS("display", "grid");
      const top = (await rows.first().boundingBox())!.y;
      const next = (await rows.last().boundingBox())!.y;
      expect(next === top).toBe(width > 680);
    } else {
      await expect(rows.first()).toHaveCSS("display", "table-row");
      await expect(page.getByRole("columnheader", { name: "Device ID" })).toBeInViewport();
    }
  }
});
