import { expect, test } from "@playwright/test";

test("account grants and credentials are locked while saving and editable on failure", async ({ page }) => {
  const reply = Promise.withResolvers<void>();
  await page.route("**/console/api/**", async route => {
    const req = route.request();
    const path = new URL(req.url()).pathname;
    if (path.endsWith("/session")) {
      return route.fulfill({ json: { user: "admin", manageUsers: true, tenants: { field: {} } } });
    }
    if (path.endsWith("/accounts") && req.method() === "POST") {
      await reply.promise;
      return route.fulfill({ status: 409, body: "账号已存在" });
    }
    return route.fulfill({
      json: { items: [], tenants: ["field"], diagnosable: {}, alertsAvailable: true },
    });
  });
  await page.goto("./#/field/people");
  await page.getByRole("button", { name: "开通人员" }).click();
  const dialog = page.getByRole("dialog");
  const generate = dialog.getByRole("button", { name: "生成随机密钥" });
  const email = dialog.getByLabel("邮箱", { exact: true });
  await dialog.getByLabel("人员账号").fill("staff");
  await email.fill("staff@example.org");
  await generate.click();
  await dialog.getByLabel("field").check();
  const grant = dialog.getByLabel(/业务写入.*命令下发.*规则修改.*通知补发/);
  await grant.check();
  const sent = page.waitForRequest(r => r.method() === "POST" && r.url().endsWith("/accounts"));
  await dialog.getByRole("button", { name: "保存", exact: true }).click();
  const body = (await sent).postDataJSON();
  try {
    expect(body.access.tenants.field.write).toBe(true);
    expect(body.email).toBe("staff@example.org");
    await expect(email).toBeDisabled();
    await expect(grant).toBeDisabled();
    await expect(generate).toBeDisabled();
    await expect(dialog.getByLabel("个人访问密钥")).toBeDisabled();
  } finally {
    reply.resolve();
  }
  await expect(dialog.getByRole("alert")).toContainText("账号已存在");
  await expect(email).toBeEditable();
  await expect(email).toHaveValue(body.email);
  await expect(generate).toBeEnabled();
  await expect(grant).toBeEnabled();
  await expect(grant).toBeChecked();
  await expect(dialog.getByLabel("个人访问密钥")).toHaveValue(body.key);
});

test("a slow directory page cannot append after saving a grant", async ({page})=>{
  let saved=false;
  const delayed=Promise.withResolvers<void>();
  await page.route("**/console/api/**", async route=>{
    const req=route.request(), url=new URL(req.url());
    if(url.pathname.endsWith("/session"))
      return route.fulfill({json:{user:"admin",manageUsers:true,tenants:{field:{}}}});
    if(req.method()==="PUT"){saved=true;return route.fulfill({status:204});}
    const more=url.searchParams.has("cursor");
    if(more) await delayed.promise;
    const username=more?"stale":saved?"updated":"staff";
    const person={username,email:username+"@example.org",revision:1,tenants:{field:{}}};
    return route.fulfill({json:{items:[person],tenants:["field"],diagnosable:{},nextCursor:saved?"":"next"}});
  });
  await page.goto("./#/field/people");
  const pending=page.waitForRequest(r=>r.url().includes("cursor=next"));
  await page.getByRole("button",{name:"加载更多"}).click();
  const old=await pending;
  await page.getByRole("button",{name:"编辑授权"}).click();
  await page.getByRole("dialog").getByRole("button",{name:"保存",exact:true}).click();
  await expect(page.getByText("updated@example.org")).toBeVisible();
  delayed.resolve();
  await expect.poll(()=>old.failure()?.errorText).toContain("ABORTED");
  await expect(page.getByText("stale")).toHaveCount(0);
});

test("saving removes unavailable tenants, including the last grant when disabling an account", async ({ page }) => {
  const updates: Record<string, unknown>[] = [];
  await page.route("**/console/api/**", route => {
    const req = route.request();
    if (req.url().endsWith("/session"))
      return route.fulfill({ json: { user: "admin", manageUsers: true, tenants: { field: {} } } });
    if (req.method() === "PUT") {
      updates.push(req.postDataJSON().access);
      return route.fulfill({ status: 200, json: {} });
    }
    const user = { username: "staff", email: "staff@example.org", revision: 3 };
    return route.fulfill({ json: {
      items: [
        { ...user, tenants: { removed: { write: true } } },
        { ...user, username: "other", email: "other@example.org", tenants: { field: { write: true }, removed: {} } },
      ],
      tenants: ["field"], diagnosable: {}, alertsAvailable: false,
    } });
  });
  await page.goto("./#/field/people");
  const edit = page.getByRole("button", { name: "编辑授权" });
  const dialog = page.getByRole("dialog");
  const save = dialog.getByRole("button", { name: "保存", exact: true });
  await edit.first().click();
  await expect(dialog.getByRole("status")).toContainText("removed");
  await save.click();
  await expect(dialog.getByRole("alert")).toContainText("请选择至少一个租户");
  expect(updates).toHaveLength(0);
  await dialog.getByLabel("停用账号").check();
  await save.click();
  await expect(dialog).toHaveCount(0);
  expect(updates[0]).toMatchObject({ disabled: true });
  expect(updates[0].tenants).toEqual({});
  await edit.last().click();
  await expect(dialog.getByRole("status")).toContainText("removed");
  await save.click();
  await expect(dialog).toHaveCount(0);
  expect(updates[1].tenants).toEqual({ field: { write: true } });
});

for (const alerts of [true, false]) {
  test(`diagnostics grants respect the available ${alerts ? "alert" : "command"} credential`, async ({ page }) => {
    await page.route("**/console/api/**", route => {
      if (route.request().url().endsWith("/session"))
        return route.fulfill({ json: { user: "admin", manageUsers: true, tenants: { field: {} } } });
      return route.fulfill({ json: {
        items: [{ username: "staff", email: "staff@example.org", revision: 3, tenants: { field: {} } }],
        tenants: ["field"], diagnosable: { field: !alerts }, alertsAvailable: alerts,
        roles: [
          { name: "alert-role", revision: 1, permissions: ["alarm:analyze"] },
          { name: "command-role", revision: 2, permissions: ["command:diagnose"] },
        ],
      } });
    });
    await page.goto("./#/field/people");
    await page.getByRole("button", { name: "编辑授权" }).click();
    const dialog = page.getByRole("dialog");
    await expect(dialog.getByLabel("诊断分析", { exact: true })).toBeDisabled();
    await dialog.getByRole("button", { name: "精细授权" }).click();
    for (const label of ["分析告警", "alert-role"])
      await expect(dialog.getByLabel(label, { exact: true })).toBeEnabled({ enabled: alerts });
    for (const label of ["诊断命令", "command-role"])
      await expect(dialog.getByLabel(label, { exact: true })).toBeEnabled({ enabled: !alerts });
  });
}
