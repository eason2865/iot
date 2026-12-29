import { expect, test } from "@playwright/test";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

test("console follows system changes until a theme is chosen and preserves input", async ({ page }) => {
  await page.route("**/console/api/session", route => route.fulfill({ status: 401 }));
  await page.emulateMedia({ colorScheme: "dark" });
  await page.goto("./");
  const root = page.locator("html");
  await expect(root).toHaveCSS("color-scheme", "dark");
  const username = page.getByLabel("人员账号");
  await username.fill("operator");
  await page.emulateMedia({ colorScheme: "light" });
  await expect(root).toHaveCSS("color-scheme", "light");
  await page.getByRole("button", { name: "切换到深色主题" }).click();
  await expect(root).toHaveCSS("color-scheme", "dark");
  await expect(username).toHaveValue("operator");
  await page.getByRole("button", { name: "English" }).click();
  await expect(page.getByRole("button", { name: "Switch to light theme" })).toBeVisible();
  await expect(root).toHaveCSS("color-scheme", "dark");
});

test("project site translates in place and remembers language and theme on mobile", async ({ page }) => {
  await page.setViewportSize({ width: 375, height: 812 });
  await page.emulateMedia({ colorScheme: "light", reducedMotion: "reduce" });
  await page.goto(pathToFileURL(resolve(import.meta.dirname, "../../../docs/site/index.html")).href);
  const root = page.locator("html");
  await expect(root).toHaveCSS("color-scheme", "light");
  await page.getByRole("tab", { name: "车辆助手" }).click();
  await page.getByRole("button", { name: "English" }).click();
  await expect(root).toHaveAttribute("lang", "en");
  await expect(page.getByRole("tab", { name: "Vehicle assistant" })).toHaveAttribute("aria-selected", "true");
  await expect(page.locator("body")).not.toContainText(/[\u4e00-\u9fff]/);
  await expect(page.locator("footer a[href$='production-deployment.md']")).toBeVisible();
  await expect(page.locator("#overviewPreview")).toHaveAttribute("src", "assets/console-overview.en.light.webp");
  await page.getByRole("button", { name: "Switch to dark theme" }).click();
  await page.reload();
  await expect(root).toHaveCSS("color-scheme", "dark");
  await expect(root).toHaveAttribute("lang", "en");
  await expect(page.locator("#overviewPreview")).toHaveAttribute("src", "assets/console-overview.en.webp");
  expect(await page.evaluate(() => document.body.scrollWidth)).toBeLessThanOrEqual(375);
  await page.getByRole("button", { name: "简体中文" }).click();
  await expect(root).toHaveAttribute("lang", "zh-CN");
  await expect(page.getByRole("button", { name: "切换到浅色主题" })).toBeVisible();
  await expect(page.locator("footer a[href$='production-deployment.zh-CN.md']")).toBeVisible();
});
