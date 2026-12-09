import { expect, test } from "@playwright/test";

test("desktop navigation covers the full overview and stays reachable while scrolling", async ({page}) => {
  await page.setViewportSize({width: 1400, height: 640});
  await page.route("**/console/api/**", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session")) return route.fulfill({json: {user: "operator", tenants: {demo: {}}}});
    if (path.endsWith("/overview")) return route.fulfill({json: {
      deviceCount: 5, commandCount: 5, unsuccessfulCommands: 0,
      hourlyTelemetry: Array(24).fill(5), windowStart: "2026-12-08T00:00:00Z",
    }});
    if (path.endsWith("/commands")) return route.fulfill({json: {
      items: Array.from({length: 5}, (_, i) => ({id: "cmd-" + i, deviceId: "sensor-01", status: "acked"})),
    }});
    throw Error("Unexpected " + path);
  });
  await page.goto("./#/demo/overview");
  await expect(page.getByText("cmd-4")).toBeVisible();
  const rail = page.getByRole("complementary");
  const height = await page.locator("main").evaluate(el => el.getBoundingClientRect().height);
  expect(height).toBeGreaterThan(640);
  expect((await rail.boundingBox())!.height).toBeCloseTo(height, 0);
  await page.evaluate(() => window.scrollTo(0, document.documentElement.scrollHeight));
  await expect(page.getByRole("navigation")).toBeInViewport();
  await expect(page.getByRole("button", {name: "退出"})).toBeInViewport();

  await page.setViewportSize({width: 390, height: 844});
  await page.evaluate(() => window.scrollTo(0, 0));
  await expect(page.getByRole("navigation")).toBeHidden();
  await page.getByRole("button", {name:"导航菜单"}).click();
  await expect(page.getByRole("navigation")).toBeInViewport();
});
