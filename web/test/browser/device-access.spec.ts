import { expect, test } from "@playwright/test";
import type { AccessProfile } from "../../src/features/devices/accessProfile";

test("reopening device access during a save shows the committed profile", async ({ page }) => {
  let stored: AccessProfile = { productId: "meter", protocol: "mqtt" };
  const reads: string[] = [];
  const commit = Promise.withResolvers<void>();
  await page.route("**/console/api/**", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session"))
      return route.fulfill({ json: { user: "operator", deviceAccess: true, tenants: { t: { registerDevices: true } } } });
    if (path.endsWith("/devices/d"))
      return route.fulfill({ json: { deviceId: "d", productId: "meter" } });
    if (path.endsWith("/access")) {
      if (route.request().method() === "PUT") {
        const update = route.request().postDataJSON();
        await commit.promise;
        stored = update;
        return route.fulfill({ status: 204 });
      }
      reads.push(stored.protocol);
      return route.fulfill({ json: stored });
    }
    return route.fulfill({ json: { items: [] } });
  });

  await page.goto("./#/t/devices/d");
  const toggle = page.getByText("接入配置", { exact: true });
  const protocol = page.getByLabel("现场协议");
  await toggle.click();
  await expect(protocol).toHaveValue("mqtt");
  await protocol.selectOption("modbus-tcp");
  await page.getByLabel("测点", { exact: true }).fill("voltage");
  const write = page.waitForRequest(r => r.method() === "PUT" && r.url().endsWith("/access"));
  await page.getByRole("button", { name: "保存接入配置" }).click();
  await write;
  await toggle.click();
  await expect(protocol).toBeHidden();
  // Wait for the native toggle handler to run before letting the server commit.
  await toggle.evaluate(summary => new Promise<void>(resolve => {
    summary.closest("details")!.addEventListener("toggle", () => resolve(), { once: true });
    summary.click();
  }));
  await expect(protocol).toBeVisible();

  const reload = page.waitForResponse(async r => r.request().method() === "GET" &&
    r.url().endsWith("/access") && (await r.json()).protocol === "modbus-tcp");
  commit.resolve();
  await reload;
  await expect(protocol).toBeEnabled();
  await expect(protocol).toHaveValue("modbus-tcp");
  expect(reads).toEqual(["mqtt", "modbus-tcp"]);
});
