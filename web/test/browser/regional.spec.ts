import { expect, test } from "@playwright/test";

test.use({ colorScheme: "light", locale: "en-US", timezoneId: "America/Los_Angeles" });

test("the sign-in screen follows browser language and remembers an explicit switch", async ({ page }) => {
  const languages: string[] = [];
  await page.route("**/console/api/session", async route => {
    languages.push(route.request().headers()["accept-language"]);
    await route.fulfill({ status: 401, body: "请登录" });
  });
  await page.goto("./");
  await expect(page.getByRole("button", { name: "Sign in", exact: true })).toBeVisible();
  await expect(page.locator("html")).toHaveAttribute("lang", "en");
  await page.getByRole("button", { name: "简体中文" }).click();
  await expect(page.getByRole("button", { name: "登录", exact: true })).toBeVisible();
  await expect(page.locator("html")).toHaveAttribute("lang", "zh-CN");
  await expect.poll(() => languages).toEqual(["en", "zh-CN"]);
});

test("English overview keeps tenant data intact", async ({page}) => {
  await page.route("**/console/api/**", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session")) return route.fulfill({json:{user:"operator",tenants:{demo:{}}}});
    if (path.endsWith("/overview")) return route.fulfill({json:{
      deviceCount:12,commandCount:1,unsuccessfulCommands:0,hourlyTelemetry:Array(24).fill(1),windowStart:"2026-11-01T07:00:00Z",
    }});
    if (path.endsWith("/commands")) return route.fulfill({json:{
      items:[{id:"demo-101",deviceId:"sensor-100",status:"acked"}],
    }});
    throw Error("Unexpected "+path);
  });
  await page.goto("./#/demo/overview");
  await expect(page.getByText("demo-101")).toBeVisible();
  await expect(page.getByRole("heading", {name:"Overview"})).toBeVisible();
  await expect(page.locator("main")).not.toContainText(/[\u4e00-\u9fff]/);
  await expect(page.getByRole("navigation")).not.toContainText(/[\u4e00-\u9fff]/);
  await page.setViewportSize({ width: 375, height: 812 });
  await page.getByRole("button", { name: "Switch to dark theme" }).click();
  await expect(page.locator("html")).toHaveCSS("color-scheme", "dark");
  page.once("dialog", dialog => dialog.accept());
  await page.getByRole("button", { name: "简体中文" }).click();
  await expect(page.getByRole("heading", { name: "工作台总览" })).toBeVisible();
  await expect(page.getByText("demo-101")).toBeVisible();
  await expect(page.locator("html")).toHaveCSS("color-scheme", "dark");
});

test("blocked storage keeps the sign-in page usable and explains a failed language switch", async ({ page }) => {
  await page.addInitScript(() => {
    for (const name of ["localStorage", "sessionStorage"])
      Object.defineProperty(window, name, { get() { throw new DOMException("blocked", "SecurityError"); } });
  });
  await page.route("**/console/api/session", route => route.fulfill({ status: 401 }));
  await page.goto("./");
  await expect(page.getByRole("button", { name: "Sign in", exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Switch to dark theme" }).click();
  await expect(page.locator("html")).toHaveCSS("color-scheme", "dark");
  const alerts: string[] = [];
  page.on("dialog", async dialog => { alerts.push(dialog.message()); await dialog.dismiss(); });
  await page.getByRole("button", { name: "简体中文" }).click();
  expect(alerts).toEqual(["Cannot save language. Check browser storage permissions."]);
  await expect(page.locator("html")).toHaveAttribute("lang", "en");
});
