import { expect, test } from "@playwright/test";
import type { AccessProfile } from "../../src/features/devices/accessProfile";

test("reopening device access during a save shows the committed profile", async ({ page }) => {
  let stored: AccessProfile = { revision: 3, productId: "meter", protocol: "mqtt" };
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
        expect(update.revision).toBe(stored.revision);
        stored = {...update, revision: stored.revision + 1};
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
  await page.getByRole("button", { name: "设备命令", exact: true }).click();
  await page.getByRole("button", { name: "遥测记录", exact: true }).click();
  await expect(protocol).toHaveValue("modbus-tcp");
  await expect(page.getByLabel("测点", {exact:true})).toHaveValue("voltage");
  const write = page.waitForRequest(r => r.method() === "PUT" && r.url().endsWith("/access"));
  await page.getByRole("button", { name: "保存接入配置" }).click();
  await write;
  await toggle.click();
  await expect(protocol).toBeHidden();
  // Wait for the native toggle handler to run before letting the server commit.
  await toggle.evaluate((summary: HTMLElement) => new Promise<void>(resolve => {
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

test("a stale access edit keeps its draft until the operator reloads", async ({page}) => {
  const current: AccessProfile = {revision: 0, productId:"meter",protocol:"mqtt"};
  await page.route("**/console/api/**",route=>{
    const path=new URL(route.request().url()).pathname;
    if(path.endsWith("/session"))return route.fulfill({json:{user:"operator",deviceAccess:true,tenants:{t:{registerDevices:true}}}});
    if(path.endsWith("/devices/d"))return route.fulfill({json:{deviceId:"d",productId:"meter"}});
    if(path.endsWith("/access")){
      if(route.request().method()==="PUT"){
        expect(route.request().postDataJSON().revision).toBe(0);
        return route.fulfill({status:409,body:"接入配置已更新，请重新读取后保存"});
      }
      return route.fulfill({json:current});
    }
    return route.fulfill({json:{items:[]}});
  });
  await page.goto("./#/t/devices/d");
  await page.getByText("接入配置",{exact:true}).click();
  await page.getByLabel("现场协议").selectOption("modbus-tcp");
  await page.getByLabel("测点",{exact:true}).fill("voltage");
  current.revision=1;
  const reread = page.waitForResponse(r => r.url().endsWith("/access") && r.request().method()==="GET");
  await page.getByRole("button",{name:"刷新",exact:true}).click();
  await reread;
  await expect(page.getByLabel("测点",{exact:true})).toHaveValue("voltage");
  await page.getByRole("button",{name:"保存接入配置"}).click();
  await expect(page.getByText("接入配置已更新，请重新读取后保存")).toBeVisible();
  await expect(page.getByLabel("测点",{exact:true})).toHaveValue("voltage");
  page.once("dialog",d=>d.accept());
  await page.getByRole("button",{name:"重新读取配置"}).click();
  await expect(page.getByLabel("现场协议")).toHaveValue("mqtt");
});

test("rejected access edits survive and committed revisions require a fresh read", async ({page})=>{
  const revisions:number[]=[];
  let stored: AccessProfile={revision:1,productId:"meter",protocol:"mqtt"};
  let offline=false;
  await page.route("**/console/api/**",route=>{
    const req=route.request(), path=new URL(req.url()).pathname;
    if(path.endsWith("/session"))return route.fulfill({json:{user:"operator",deviceAccess:true,tenants:{t:{registerDevices:true}}}});
    if(path.endsWith("/devices/d"))return route.fulfill({json:{deviceId:"d",productId:"meter"}});
    if(!path.endsWith("/access"))return route.fulfill({json:{items:[]}});
    if(req.method()==="PUT"){
      revisions.push(req.postDataJSON().revision);
      if(revisions.length===1)return route.fulfill({status:400,body:"rejected"});
      stored={...req.postDataJSON(),revision:stored.revision+1};
      offline=revisions.length===2;
      return route.fulfill({status:204});
    }
    return offline?route.fulfill({status:503,body:"offline"}):route.fulfill({json:stored});
  });
  await page.goto("./#/t/devices/d");
  await page.getByText("接入配置",{exact:true}).click();
  await page.getByLabel("现场协议").selectOption("modbus-tcp");
  const metric=page.getByLabel("测点",{exact:true});
  await metric.fill("voltage");
  const save=page.getByRole("button",{name:"保存接入配置"});
  await save.click();
  await expect(page.getByRole("alert")).toContainText("rejected");
  await expect(metric).toHaveValue("voltage");
  await save.click();
  await expect(page.getByRole("alert")).toContainText("提交成功，刷新失败");
  await expect(save).toBeDisabled();
  offline=false;
  await page.getByRole("button",{name:"重新读取",exact:true}).click();
  await expect(save).toBeEnabled();
  await save.click();
  await expect.poll(()=>revisions).toEqual([1,1,2]);
});

test("global refresh supersedes a pending access read without reopening the panel", async ({ page }) => {
  let reads = 0;
  const release = Promise.withResolvers<void>();
  await page.route("**/console/api/**", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session")) return route.fulfill({json:{user:"operator",deviceAccess:true,tenants:{t:{registerDevices:true}}}});
    if (path.endsWith("/devices/d")) return route.fulfill({json:{deviceId:"d",productId:"meter"}});
    if (path.endsWith("/access")) {
      const revision = ++reads;
      if (revision === 1) await release.promise;
      return route.fulfill({json:{revision,productId:"meter",protocol:revision === 1 ? "mqtt" : "modbus-tcp",unitId:7}});
    }
    return route.fulfill({json:{items:[]}});
  });
  await page.goto("./#/t/devices/d");
  await page.getByText("接入配置",{exact:true}).click();
  await expect.poll(() => reads).toBe(1);
  await page.getByRole("button",{name:"刷新",exact:true}).click();
  await expect.poll(() => reads).toBe(2);
  release.resolve();
  await expect(page.getByLabel("现场协议")).toHaveValue("modbus-tcp");
});
