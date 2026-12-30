import { expect, test } from "@playwright/test";

const enabled = { status: 401, headers: { "X-Console-OIDC": "1" } };

test("OIDC sign-in sends only the return route, then restores the account and allows logout", async ({ page }) => {
  let signedIn = false;
  await page.route("**/console/api/session", route => {
    if (route.request().method() === "DELETE") {
      signedIn = false;
      return route.fulfill({ status: 204 });
    }
    return route.fulfill(signedIn ? { json: { user: "reader", tenants: { factory: {} } } } : enabled);
  });
  await page.route("**/console/api/oidc/start", route => route.fulfill({ json: { url: "https://idp.example/auth" } }));
  await page.goto("./#/factory/tenants");
  const destination = page.url();
  await page.route("https://idp.example/auth", route => {
    signedIn = true;
    return route.fulfill({ status: 303, headers: { location: destination } });
  });
  await page.getByLabel("人员账号").fill("local");
  await page.getByLabel("个人访问密钥").fill("local-key");
  await page.getByRole("tab", { name: "统一登录" }).click();
  await expect(page.getByLabel("个人访问密钥")).toBeHidden();
  const start = page.waitForRequest("**/console/api/oidc/start");
  await page.getByRole("button", { name: "前往统一登录" }).click();
  const request = await start;
  expect(request.method()).toBe("POST");
  expect(request.headers()["x-console-request"]).toBe("1");
  expect(request.postDataJSON()).toEqual({ fragment: "#/factory/tenants" });
  await expect(page.getByText("reader", { exact: true })).toBeVisible();
  await expect(page).toHaveURL(destination);
  await page.getByRole("button", { name: "退出" }).click();
  await expect(page.getByRole("tab", { name: "账号登录" })).toHaveAttribute("aria-selected", "true");
});

test("OIDC callback errors are removed from the URL and local sign-in remains usable", async ({ page }) => {
  await page.route("**/console/api/session", route => route.fulfill(enabled));
  await page.route("**/console/api/oidc/start", route => route.fulfill({ status: 503, body: "统一登录服务暂不可用，请稍后重试" }));
  await page.goto("./?oidc=denied");
  await expect(page.getByRole("alert")).toHaveText("此身份尚未获得访问权限，请联系管理员");
  await expect(page).toHaveURL(/\/console\/$/);
  await page.getByRole("button", { name: "前往统一登录" }).click();
  await expect(page.getByRole("alert")).toHaveText("统一登录服务暂不可用，请稍后重试");
  await page.getByRole("tab", { name: "统一登录" }).press("ArrowLeft");
  await expect(page.getByRole("tab", { name: "账号登录" })).toBeFocused();
  await expect(page.getByLabel("人员账号")).toBeVisible();
  await expect(page.getByRole("alert")).toHaveCount(0);
});

test.describe("mobile login", () => {
  test.use({ locale: "en-US", viewport: { width: 320, height: 568 }, isMobile: true, hasTouch: true });

  test("explains a missing verified email and clears the callback error", async ({ page }) => {
    await page.route("**/console/api/session", route => route.fulfill(enabled));
    await page.goto("./?oidc=email");
    await expect(page.getByRole("alert")).toHaveText("Your organization did not provide a verified email address. Contact your administrator.");
    await expect(page).toHaveURL(/\/console\/$/);
    await expect(page.getByRole("button", { name: "Continue with SSO" })).toBeEnabled();
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(320);
  });

  test("shows the local fallback without contacting an unconfigured provider", async ({ page }) => {
    await page.route("**/console/api/session", route => route.fulfill({ status: 401 }));
    await page.goto("./");
    await page.getByRole("tab", { name: "Single sign-on" }).tap();
    await expect(page.getByText(/Single sign-on is not configured/)).toBeVisible();
    await expect(page.getByRole("button", { name: "Continue with SSO" })).toHaveCount(0);
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(320);
    await page.getByRole("tab", { name: "Account" }).tap();
    await expect(page.getByRole("button", { name: "Sign in", exact: true })).toBeEnabled();
  });
});

test("new OIDC accounts await grants and cannot receive a local key", async ({ page }) => {
  await page.route("**/console/api/session", route => route.fulfill(enabled));
  await page.goto("./?oidc=pending");
  await expect(page.getByRole("alert")).toContainText("账号待授权");
  await page.route("**/console/api/session", route => route.fulfill({ json: {
    user: "admin", manageUsers: true, tenants: { factory: {} },
  } }));
  await page.route("**/console/api/accounts", route => route.fulfill({ json: {
    items: [{ username: "oidc-42", revision: 1, oidcOnly: true, tenants: {},
      displayName: "Alice", email: "alice@example.org" }],
    tenants: ["factory"], diagnosable: {}, alertsAvailable: false,
  } }));
  await page.goto("./#/factory/people");
  await page.reload();
  const row = page.getByRole("row").filter({ hasText: "oidc-42" });
  for (const value of ["待授权", "OIDC", "Alice", "alice@example.org"]) await expect(row).toContainText(value);
  await row.getByRole("button", { name: "编辑授权" }).click();
  const dialog = page.getByRole("dialog");
  const email = dialog.getByLabel("邮箱", { exact: true });
  await expect(email).toHaveValue("alice@example.org");
  await expect(email).not.toBeEditable();
  await expect(dialog.getByText("统一登录账号不支持个人访问密钥")).toBeVisible();
  await expect(dialog.getByRole("button", { name: "生成随机密钥" })).toHaveCount(0);
  await dialog.getByLabel("factory").check();
  const saved = page.waitForRequest("**/console/api/accounts/oidc-42");
  await page.route("**/console/api/accounts/oidc-42", route => route.fulfill({ status: 200, json: {} }));
  await dialog.getByRole("button", { name: "保存", exact: true }).click();
  const body = (await saved).postDataJSON();
  expect(body.access.tenants).toEqual({ factory: { write: false, diagnose: false } });
  expect(body).not.toHaveProperty("email");
  expect(body.key).toBe("");
});

test("local accounts require a unique email on creation and cannot clear it when editing", async ({ page }) => {
  await page.route("**/console/api/session", route => route.fulfill({ json: {
    user: "admin", manageUsers: true, tenants: { factory: {} },
  } }));
  let revision = 0, email = "";
  await page.route(/\/console\/api\/accounts(?:\/staff)?$/, route => {
    const request = route.request();
    if (request.method() === "GET") return route.fulfill({ json: {
      items: revision ? [{ username: "staff", revision, email, tenants: { factory: {} } }] : [],
      tenants: ["factory"], diagnosable: {},
    } });
    const body = request.postDataJSON();
    if (body.email === "taken@example.org")
      return route.fulfill({ status: 409, body: "邮箱已被其他账号使用" });
    email = body.email ?? email;
    revision++;
    return route.fulfill({ json: { username: "staff", revision } });
  });
  await page.goto("./#/factory/people");
  await page.getByRole("button", { name: "开通人员" }).click();
  const dialog = page.getByRole("dialog");
  const input = dialog.getByLabel("邮箱", { exact: true });
  const save = dialog.getByRole("button", { name: "保存", exact: true });
  await dialog.getByLabel("人员账号").fill("staff");
  await dialog.getByRole("button", { name: "生成随机密钥" }).click();
  await dialog.getByLabel("factory").check();
  await expect(input).toHaveAccessibleDescription(/无需邮件验证.*组织确认/);
  const expectRequiredEmail = async () => {
    await save.click();
    await expect(input).toBeFocused();
    expect(await input.evaluate((el: HTMLInputElement) => el.validity.valueMissing)).toBe(true);
  };
  await expectRequiredEmail();
  await input.fill("missing-domain");
  await save.click();
  await expect(input).toBeFocused();
  expect(await input.evaluate((el: HTMLInputElement) => el.validity.typeMismatch)).toBe(true);
  await input.fill("taken@example.org");
  await save.click();
  await expect(dialog.getByRole("alert")).toHaveText("邮箱已被其他账号使用");
  await expect(input).toHaveValue("taken@example.org");
  await input.fill("staff@example.org");
  const created = page.waitForRequest(r => r.method() === "POST" && r.url().endsWith("/accounts"));
  await save.click();
  const body = (await created).postDataJSON();
  expect(body.email).toBe("staff@example.org");
  expect(body.access).not.toHaveProperty("email");
  expect(body.key).toHaveLength(64);

  await page.setViewportSize({ width: 375, height: 812 });
  await expect(page.getByText("staff@example.org", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "编辑授权" }).click();
  await expect(input).toHaveValue("staff@example.org");
  await expect(dialog.getByLabel("factory")).toBeChecked();
  expect(await dialog.evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true);
  await input.clear();
  await expectRequiredEmail();
  await input.fill("staff+ops@example.org");
  const changed = page.waitForRequest(r => r.method() === "PUT" && r.url().endsWith("/accounts/staff"));
  await save.click();
  expect((await changed).postDataJSON()).toMatchObject({
    email: "staff+ops@example.org", key: "", access: { tenants: { factory: {} } },
  });
  await expect(page.getByText("staff+ops@example.org", { exact: true })).toBeVisible();
});
