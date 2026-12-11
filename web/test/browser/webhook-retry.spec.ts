import { expect, test } from "@playwright/test";

test("a tenant writer queues a failed delivery from device alarms", async ({ page }) => {
  const event = { id: "9007199254740993", alarmId: "21", event: "retired", createdAt: "2026-01-01T00:00:00Z" };
  let retries = 0;
  await page.route("**/console/api/**", route => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session"))
      return route.fulfill({ json: { user: "operator", fleet: true, tenants: { field: { write: true } } } });
    const root = "/console/api/tenants/field/fleet";
    switch (path.slice(root.length)) {
      case "/models": return route.fulfill({json:{items:[],hasMore:false}});
      case "/rules":
        return route.fulfill({ json: {items:[],next:""} });
      case "/devices":
      case "/alarms":
        return route.fulfill({ json: { items: [], next: "" } });
      case "/webhook-failures":
        return route.fulfill({ json: { items: retries ? [] : [event], next: "" } });
      case `/webhook-failures/${event.id}/retries`:
        expect(route.request().method()).toBe("POST");
        retries++;
        return route.fulfill({ status: 204 });
      default:
        throw new Error("Unexpected request " + path);
    }
  });
  await page.goto("./#/field/fleet");
  await page.getByRole("button", { name: "设备告警" }).click();
  const retry = page.getByRole("button", { name: "补发通知" });
  await expect(page.getByText("#21 · 退役关闭", {exact: true})).toBeVisible();
  await expect(page.getByText(event.id, { exact: true })).toBeVisible();
  page.once("dialog", d => d.dismiss());
  await retry.click();
  await expect(retry).toBeVisible();
  expect(retries).toBe(0);
  page.once("dialog", d => d.accept());
  await retry.click();
  await expect(page.getByText("已加入补发队列，等待接收端确认")).toBeVisible();
  await expect(retry).toHaveCount(0);
  expect(retries).toBe(1);
});
