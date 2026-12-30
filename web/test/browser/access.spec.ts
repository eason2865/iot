import { expect, test } from "@playwright/test";

test("refreshing tenant access updates the directory and role-based navigation", async ({ page }) => {
  let operator = true;
  await page.route("**/console/api/session", route => route.fulfill({ json: {
    user: "operator", fleet: true, audit: operator, manageUsers: operator, platformAlerts: operator,
    tenants: operator ? { demo: { write: true }, lab: {} } : { demo: {} },
  } }));
  await page.goto("./#/demo/tenants");
  const nav = page.getByRole("navigation");
  await expect(nav.getByRole("button")).toHaveCount(9);
  await expect(page.getByRole("row", { name: /lab/ })).toBeVisible();
  const writeGrant = page.getByText(/业务写入.*命令下发.*规则修改.*通知补发/);
  await expect(writeGrant).toBeVisible();
  operator = false;
  await page.getByRole("button", { name: "刷新", exact: true }).click();
  await expect(nav.getByRole("button")).toHaveCount(5);
  await expect(page.getByRole("row", { name: /lab/ })).toHaveCount(0);
  await expect(writeGrant).toHaveCount(0);
});

test("refresh preserves the applied audit action until a new search", async ({ page }) => {
  const queries: string[] = [];
  await page.route("**/console/api/session", route => route.fulfill({ json: {
    user: "auditor", audit: true, tenants: { demo: {} },
  } }));
  await page.route("**/console/api/audit-events?*", route => {
    queries.push(new URL(route.request().url()).searchParams.get("action") || "");
    return route.fulfill({ json: { items: [], nextCursor: "" } });
  });
  await page.goto("./#/demo/audit");
  const action = page.getByLabel("操作", { exact: true });
  await action.selectOption("ota.rollout.control");
  await page.getByRole("button", { name: "查询" }).click();
  await expect.poll(() => queries.length).toBe(2);
  await action.selectOption("insight.run.create");
  await page.getByRole("button", { name: "刷新", exact: true }).click();
  await expect.poll(() => queries).toEqual(["", "ota.rollout.control", "ota.rollout.control"]);
  await expect(action).toHaveValue("insight.run.create");
});

test("account audit details flag SSO email changes alongside key changes", async ({ page }) => {
  await page.route("**/console/api/session", route => route.fulfill({ json: {
    user: "auditor", audit: true, tenants: { demo: {} },
  } }));
  const access = { tenants: { demo: {} } };
  await page.route("**/console/api/audit-events?*", route => route.fulfill({ json: {
    items: [{
      id: "1", at: new Date().toISOString(), actor: "admin", target: "staff", action: "account.update", status: 200,
      changes: { before: access, after: access, keyChanged: true, emailChanged: true },
    }],
  } }));
  await page.goto("./#/demo/audit");
  await page.getByRole("button", { name: "授权变化" }).click();
  await expect(page.getByText("邮箱已变更")).toBeVisible();
  await expect(page.getByText("已设置新的个人访问密钥")).toBeVisible();
});
