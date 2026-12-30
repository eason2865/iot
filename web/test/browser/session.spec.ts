import { expect, test, type Page } from "@playwright/test";

const oldSession = { user: "OldOperator", manageUsers: true, tenants: { old: {} } };
const newSession = { user: "NewOperator", tenants: { current: {} } };

// Delay returning an already parsed response. Aborting the network alone
// cannot prevent this result from reaching the caller.
async function delaySessionRead(page: Page, read: number) {
  await page.addInitScript(index => {
    const json = Response.prototype.json;
    let reads = 0;
    Response.prototype.json = async function () {
      const data = await json.call(this);
      if (this.url.endsWith("/console/api/session") && ++reads === index) {
        await new Promise<void>(resolve => {
          window.addEventListener("release-session", () => resolve(), { once: true });
          document.documentElement.dataset.sessionPending = "true";
        });
      }
      return data;
    };
  }, read);
}

async function releaseSessionRead(page: Page) {
  await page.evaluate(() => {
    window.dispatchEvent(new Event("release-session"));
    return new Promise<void>(resolve => requestAnimationFrame(() => resolve()));
  });
}

async function login(page: Page) {
  await page.getByLabel("人员账号").fill(newSession.user);
  await page.getByLabel("个人访问密钥").fill("test-key");
  await page.getByRole("button", { name: "登录", exact: true }).click();
  await expect(page.getByText(newSession.user, { exact: true })).toBeVisible();
}

for (const logout of [false, true]) {
  test(`late startup session cannot replace ${logout ? "a completed logout" : "a new login"}`, async ({ page }) => {
    await delaySessionRead(page, 1);
    let signedIn = false;
    await page.route("**/console/api/**", route => {
      const request = route.request();
      if (!request.url().endsWith("/session")) return route.fulfill({ json: {} });
      if (request.method() === "GET") return route.fulfill({ json: signedIn ? newSession : oldSession });
      signedIn = request.method() === "POST";
      return route.fulfill({ status: 204 });
    });
    await page.goto("./#/current/tenants");
    await expect(page.locator("html")).toHaveAttribute("data-session-pending", "true");
    await login(page);
    const signIn = page.getByRole("button", { name: "登录", exact: true });
    if (logout) {
      await page.getByRole("button", { name: "退出" }).click();
      await expect(signIn).toBeVisible();
    }
    await releaseSessionRead(page);
    await expect(page.getByText(oldSession.user, { exact: true })).toHaveCount(0);
    await expect(page.getByRole("button", { name: "人员与角色" })).toHaveCount(0);
    if (logout) {
      await expect(signIn).toBeVisible();
      await expect(page.getByRole("navigation")).toHaveCount(0);
    } else {
      await expect(page.getByText(newSession.user, { exact: true })).toBeVisible();
      await expect(page.getByRole("row", { name: /current/ })).toBeVisible();
    }
  });
}

test("a rejected login keeps its error when startup finishes late", async ({ page }) => {
  await delaySessionRead(page, 1);
  await page.route("**/console/api/session", route => route.request().method() === "GET"
    ? route.fulfill({ json: oldSession })
    : route.fulfill({ status: 401, body: "invalid credentials" }));
  await page.goto("./");
  await expect(page.locator("html")).toHaveAttribute("data-session-pending", "true");
  await expect(page.getByRole("status")).toHaveText("正在检查登录状态…");
  await page.getByLabel("人员账号").fill(newSession.user);
  await page.getByLabel("个人访问密钥").fill("wrong");
  await page.getByRole("button", { name: "登录", exact: true }).click();
  await expect(page.getByRole("alert")).toHaveText("invalid credentials");
  await releaseSessionRead(page);
  await expect(page.getByRole("alert")).toHaveText("invalid credentials");
  await expect(page.getByRole("status")).toHaveCount(0);
  await expect(page.getByRole("navigation")).toHaveCount(0);
});

test("logout supersedes a pending permission refresh even when logout fails", async ({ page }) => {
  await delaySessionRead(page, 2);
  let reads = 0;
  await page.route("**/console/api/session", route => {
    if (route.request().method() === "DELETE") return route.fulfill({ status: 503, body: "logout offline" });
    return route.fulfill({ json: ++reads === 1 ? newSession : oldSession });
  });
  await page.goto("./#/current/tenants");
  await page.getByRole("button", { name: "刷新", exact: true }).click();
  await expect(page.locator("html")).toHaveAttribute("data-session-pending", "true");
  const logout = page.getByRole("button", { name: "退出" });
  await logout.click();
  await expect(page.getByRole("alert")).toHaveText("logout offline");
  await releaseSessionRead(page);
  await expect(page.getByText(newSession.user, { exact: true })).toBeVisible();
  await expect(page.getByRole("button", { name: "人员与角色" })).toHaveCount(0);
  await expect(page.getByRole("alert")).toHaveText("logout offline");
  await expect(logout).toBeEnabled();
});

test("an active permission refresh still signs out an expired session", async ({ page }) => {
  let expired = false;
  await page.route("**/console/api/session", route => expired
    ? route.fulfill({ status: 401, body: "请登录" })
    : route.fulfill({ json: newSession }));
  await page.goto("./#/current/tenants");
  await expect(page.getByText(newSession.user, { exact: true })).toBeVisible();
  expired = true;
  await page.getByRole("button", { name: "刷新", exact: true }).click();
  await expect(page.getByRole("button", { name: "登录", exact: true })).toBeEnabled();
  await expect(page.getByRole("navigation")).toHaveCount(0);
});

test("an administrator can manage accounts and audit without a tenant", async ({ page }) => {
  let signedIn = false;
  const tenantRequests: string[] = [];
  const platform = { manageUsers: true, audit: true, tenants: {} };
  await page.route("**/console/api/**", route => {
    const request = route.request();
    const path = new URL(request.url()).pathname;
    if (path.endsWith("/session")) {
      if (request.method() === "POST") {
        signedIn = true;
        return route.fulfill({ status: 204 });
      }
      return signedIn
        ? route.fulfill({ json: { user: newSession.user, ...platform } })
        : route.fulfill({ status: 401 });
    }
    if (path.includes("/tenants/")) tenantRequests.push(path);
    if (path.endsWith("/audit-events")) {
      const entry = { at: new Date().toISOString(), actor: "admin", status: 200 };
      return route.fulfill({ json: { items: [
        { ...entry, id: "1", action: "fleet.rule.update", target: "42" },
        { ...entry, id: "2", action: "account.oidc.link", target: "staff",
          changes: { before: platform, after: platform, keyChanged: false } },
      ] } });
    }
    return route.fulfill({ json: { items: [], tenants: ["valid"], diagnosable: {} } });
  });
  await page.goto("./#/removed/devices/old");
  await login(page);
  await expect(page).toHaveURL(/#\/people$/);
  await expect(page.getByRole("button", { name: "开通人员" })).toBeVisible();
  await expect(page.getByRole("button", { name: "设备管理" })).toHaveCount(0);
  await page.getByRole("button", { name: "操作审计" }).click();
  await expect(page).toHaveURL(/#\/audit$/);
  await page.reload();
  await expect(page.getByRole("row").filter({ hasText: "替换业务告警规则" })).toContainText("42");
  await page.getByRole("button", { name: "授权变化" }).click();
  await expect(page.locator(".change-state")).toHaveCount(2);
  await expect(page.getByText("账号尚未开通")).toHaveCount(0);
  expect(tenantRequests).toEqual([]);
});

test("an account with no remaining access gets guidance instead of a tenant route", async ({ page }) => {
  await page.route("**/console/api/session", route => route.fulfill({ json: { user: "staff", tenants: {} } }));
  await page.goto("./#/old/commands");
  await expect(page).toHaveURL(/#\/tenants$/);
  await expect(page.getByRole("status")).toContainText("暂无可用租户");
  await expect(page.getByRole("button", { name: "人员与角色" })).toHaveCount(0);
});

test("a platform bookmark survives a new tenant grant without shadowing tenant names", async ({ page }) => {
  let tenant = "west,plant";
  await page.route("**/console/api/**", route => route.fulfill({ json:
    route.request().url().endsWith("/session")
      ? { user: "admin", manageUsers: true, tenants: { [tenant]: {} } }
      : { items: [], tenants: [tenant], diagnosable: {} },
  }));
  await page.goto("./#/people");
  await expect(page).toHaveURL(/#\/west%2Cplant\/people$/);
  await expect(page.getByRole("button", { name: "开通人员" })).toBeVisible();
  tenant = "people";
  await page.goto("./?new-session=1#/people");
  await expect(page.getByRole("button", { name: "工作台总览" })).toBeVisible();
  await expect(page).toHaveURL(/#\/people$/);
});
