import { expect, test } from "@playwright/test";

for (const scenario of ["success", "retry", "leave"] as const) {
  test(`opening the access profile during command submission: ${scenario}`, async ({ page }) => {
    let release!: () => void;
    const hold = new Promise<void>(resolve => { release = resolve; });
    const keys: string[] = [];
    await page.route("**/console/api/**", async route => {
      const path = new URL(route.request().url()).pathname;
      const json = (body: unknown) => route.fulfill({ json: body });
      if (path.endsWith("/session")) return json({ user: "operator", deviceAccess: true, tenants: { t: { write: true } } });
      if (path.endsWith("/devices/d/commands") && route.request().method() === "POST") {
        expect(route.request().postDataJSON()).toEqual({ payload: {}, ttlSeconds: 45 });
        keys.push(route.request().headers()["idempotency-key"]);
        if (keys.length === 1) {
          await hold;
          if (scenario === "retry") return route.fulfill({ status: 503, body: "服务暂不可用" });
        }
        return json({ id: "cmd-1" });
      }
      if (path.endsWith("/access")) return json({ protocol: "mqtt", productId: "sensor" });
      if (path.endsWith("/devices/d")) return json({ deviceId: "d", productId: "sensor" });
      if (path.endsWith("/commands/cmd-1")) return json({ id: "cmd-1", deviceId: "d", status: "created", expiresAt: new Date(Date.now() + 45000).toISOString() });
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
    const response = page.waitForResponse(r => r.url().endsWith("/devices/d/commands") && r.request().method() === "POST");
    release();
    await response;
    if (scenario === "leave") {
      await expect(page).toHaveURL(/#\/t\/devices$/);
      return;
    }
    if (scenario === "retry") {
      await expect(page.getByRole("alert")).toHaveText("服务暂不可用");
      await expect(page.getByRole("button", { name: "设备命令" })).toBeEnabled();
      await send.click();
      await expect.poll(() => keys.length).toBe(2);
      expect(keys[1]).toBe(keys[0]);
    }
    expect(keys[0]).toBeTruthy();
    await expect(page).toHaveURL(/#\/t\/commands\/cmd-1$/);
    await expect(page.getByText(/剩余 \d+ 秒/)).toBeVisible();
  });
}
