import { expect, test, type Page } from "@playwright/test";

test("confirming and refreshing an older alarm keeps the loaded page and its notes", async ({ page }) => {
  const rule = {id: "1", productId: "meter", modelVersion: 1, metric: "offline", durationSeconds: 5};
  let external = {};
  const alarm = (id: number) => ({...(id === 51 ? external : {}), id: String(id), deviceId: "meter-" + id, rule, openedAt: "2026-12-01T00:00:00Z"});
  const older = {...alarm(1), id: "9007199254740993", retiredAt: "2026-12-01T00:30:00Z", confirmedBy: "", confirmedAt: "", note: ""};
  await page.route("**/console/api/**", async route => {
    const url = new URL(route.request().url());
    const path = url.pathname.split("/fleet/").pop();
    if (url.pathname.endsWith("/session"))
      return route.fulfill({json:{user:"operator", fleet:true, tenants:{field:{write:true}}}});
    switch (path) {
      case "devices": case "webhook-failures": return route.fulfill({json:{items:[], next:""}});
      case "models": return route.fulfill({json:{items:[2,1].map(version=>({id:"meter",label:"电表型号"+version,version,metricLabels:{}})),hasMore:false}});
      case "models/meter/versions/2": return route.fulfill({json:{id:"meter",version:2,metrics:[]}});
      case "rules": return route.fulfill({json:{items:[rule],next:""}});
      case "alarms": return route.fulfill({json:url.searchParams.get("before")==="2"
        ? {items:[older],next:""} : {items:Array.from({length:50}, (_,i)=>alarm(51-i)),next:"2"}});
      case "alarms/9007199254740993/confirmation":
        expect(route.request().method()).toBe("POST");
        Object.assign(older, {confirmedBy:"shift-lead",confirmedAt:"2026-12-01T01:00:00Z",note:route.request().postDataJSON().note});
        return route.fulfill({status:204});
      case "alarms/9007199254740993": return route.fulfill({json:older});
      default: throw Error("Unexpected route " + path);
    }
  });
  await page.goto("./#/field/fleet");
  await page.getByRole("button",{name:"设备告警"}).click();
  await expect(page.getByRole("cell",{name:"电表型号1 · v1",exact:true})).toBeVisible();
  await page.getByRole("button",{name:"加载更多",exact:true}).click();
  const row = page.getByRole("row").filter({has:page.getByRole("button",{name:"设备离线 · #9007199254740993",exact:true})});
  await expect(row).toContainText("已关闭");
  await row.getByRole("button").click();
  await page.getByLabel("处理记录").fill("已联系现场");
  await page.getByRole("button",{name:"确认告警"}).click();
  await expect(row).toContainText("已确认");
  const refresh = page.waitForResponse(r => r.url().endsWith("/alarms?before=2"));
  await page.getByRole("button",{name:"刷新",exact:true}).click();
  await refresh;
  await expect(row).toContainText("已确认");
  await expect(page.getByText("shift-lead",{exact:false})).toBeVisible();
  await expect(page.getByText("已联系现场",{exact:true})).toBeVisible();
  await page.getByRole("button",{name:"设备离线 · #51",exact:true}).click();
  await expect(page.getByRole("button",{name:"确认告警"})).toBeVisible();
  external = {confirmedBy:"other",confirmedAt:"2026-12-01T01:30:00Z",note:"已复核现场"};
  await page.getByRole("button",{name:"产品物模型"}).click();
  await page.getByRole("button",{name:"设备告警"}).click();
  await expect(page.getByText("已复核现场",{exact:true})).toBeVisible();
  await expect(page.getByRole("button",{name:"确认告警"})).toHaveCount(0);
  await expect(page.getByRole("button",{name:"设备离线 · #51",exact:true})).toBeVisible();
});

test("device workspace stays usable while the model directory is loading", async ({page}) => {
  let release!: () => void;
  const pending = new Promise<void>(resolve => {release = resolve});
  await page.route("**/console/api/**", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session")) return route.fulfill({json:{user:"operator",fleet:true,tenants:{field:{}}}});
    if (path.endsWith("/devices")) return route.fulfill({json:{items:[{deviceId:"field-meter",productId:"meter",modelVersion:0,lifecycle:"active"}],next:""}});
    if (path.endsWith("/models")) {
      await pending;
      return route.fulfill({json:{items:[],hasMore:false}});
    }
    throw Error("Unexpected route "+path);
  });
  try {
    await page.goto("./#/field/fleet");
    await expect(page.getByText("field-meter",{exact:true})).toBeVisible();
    await expect(page.getByRole("button",{name:"能源站点"})).toBeEnabled();
  } finally {release();}
});

test("both device pages use the bound model when configuring Modbus", async ({ page }) => {
  const metric = { key: "temp", label: "温度", unit: "°C", min: 0, max: 100 };
  const model = { id: "gateway", version: 1, label: "网关", metrics: [metric] };
  const device = (id: string) => ({
    deviceId: id, productId: model.id, modelVersion: id === "bound" ? 1 : 0, lifecycle: "active",
  });
  let saved = "";
  await page.route("**/console/api/**", async route => {
    const url = new URL(route.request().url());
    const path = url.pathname;
    const json = (value: unknown) => route.fulfill({ json: value });
    if (path.endsWith("/session")) return json({ user: "operator", fleet: true, deviceAccess: true, tenants: { field: { registerDevices: true } } });
    if (path.endsWith("/access")) {
      if (route.request().method() === "PUT") {
        saved = route.request().postDataJSON().registers[0].metric;
        return route.fulfill({ status: 204 });
      }
      return json({ productId: model.id, protocol: "mqtt" });
    }
    if (path.endsWith("/devices")) return json({ items: [device("raw"), device("bound")], next: "" });
    if (path.endsWith("/models")) return json({ items: [
      { ...model, version: 2, label: "新网关", metricLabels: { temp: "温度" } },
      { ...model, metricLabels: { temp: "温度" } },
    ], hasMore: false });
    if (path.endsWith("/versions/1")) return json(model);
    if (path.endsWith("/shadow")) return json({ desired: {}, reported: {}, version: 1 });
    if (path.endsWith("/telemetry")) return json({ items: [], nextCursor: "" });
    if (path.endsWith("/status")) return json({ online: true });
    if (path.endsWith("/history")) return json({ metric, bucketMs: 360000, points: [] });
    if (path.endsWith("/insights/temp")) return json({ profile: { revision: 0 }, recent: [] });
    if (/\/devices\/(bound|raw)$/.test(path)) return json(device(path.split("/").pop()!));
    throw Error("Unexpected " + path);
  });
  for (const view of ["devices", "fleet"]) {
    for (const id of ["raw", "bound"]) {
      await page.goto("./#/field/" + view + "/" + id);
      if (view === "devices") await page.getByText("接入配置", { exact: true }).click();
      if (view === "fleet") await expect(page.getByRole("cell", { name: "网关 · v1", exact: true })).toBeVisible();
      const form = page.locator("form.access-profile");
      await form.getByLabel("现场协议").selectOption("modbus-tcp");
      if (id === "raw") {
        await form.getByRole("textbox", { name: "测点" }).fill("customTemp");
      } else {
        await expect(form.getByRole("combobox", { name: "测点" })).toHaveValue("temp");
        await expect(form.getByRole("textbox", { name: "测点" })).toHaveCount(0);
      }
      const update = page.waitForResponse(r => r.request().method() === "PUT" && r.url().endsWith("/access"));
      await form.getByRole("button", { name: "保存接入配置" }).click();
      await update;
      expect(saved).toBe(id === "raw" ? "customTemp" : "temp");
    }
  }
});

test("model pages are fetched on demand and publication finds an off-page product", async ({page}) => {
  const metric = {key:"temp", label:"温度", min:0, max:100, unit:""};
  const first = {id:"alpha", label:"A", version:1, metricLabels:{temp:"温度"}};
  const second = {...first, id:"zeta", label:"Z", version:7};
  const pages: string[] = [];
  const lookup = Promise.withResolvers<void>();
  const attempts: number[] = [];
  let submittedKey = "";
  let published: number | undefined;
  await page.route("**/console/api/**", async route => {
    const url = new URL(route.request().url());
    if (url.pathname.endsWith("/session"))
      return route.fulfill({json:{user:"operator",fleet:true,tenants:{field:{registerDevices:true}}}});
    if (url.pathname.endsWith("/devices")) return route.fulfill({json:{items:[],next:""}});
    if (url.pathname.endsWith("/models")) {
      if (route.request().method() === "POST") {
        submittedKey = route.request().postDataJSON().metrics[0].key;
        published = route.request().postDataJSON().version;
        attempts.push(published!);
        if (attempts.length === 1) {
          second.version = published!;
          return route.fulfill({ status: 503, body: "响应丢失" });
        }
        if (attempts.length === 3) {
          second.version = published!;
          return route.fulfill({status:409,body:"版本已占用"});
        }
        second.version = published!;
        if (published === 11) await page.evaluate(() => {
          const write = Storage.prototype.setItem;
          Storage.prototype.setItem = function(key, value) {
            if (key.startsWith("fleet-attempts:")) throw Error("write denied");
            write.call(this, key, value);
          };
        });
        return route.fulfill({status:204});
      }
      pages.push(url.search);
      if (url.searchParams.has("product")) await lookup.promise;
      return route.fulfill({json:url.search ? {items:[second],hasMore:false} : {items:[first],hasMore:true}});
    }
    if (url.pathname.endsWith("/alpha/versions/1"))
      return route.fulfill({json:{...first, metrics:[metric]}});
    throw Error("Unexpected route "+url);
  });
  await page.goto("./#/field/fleet");
  await page.getByRole("button",{name:"产品物模型"}).click();
  const more = page.getByRole("button",{name:"加载更多模型"});
  await expect(more).toBeEnabled();
  expect(pages).toEqual([""]);
  await more.click();
  await expect(page.getByText("Z · zeta")).toBeVisible();
  expect(pages).toEqual(["","?afterProduct=alpha&afterVersion=1"]);
  await page.getByRole("button",{name:"刷新",exact:true}).click();
  await expect(more).toBeVisible();
  await page.getByRole("button",{name:"查看定义"}).click();
  await page.getByRole("button",{name:"载入定义"}).click();
  await page.getByLabel("产品 ID",{exact:true}).fill("zeta");
  await page.getByRole("button",{name:"发布下一版本"}).click();
  await expect.poll(() => pages.at(-1)).toBe("?product=zeta");
  await expect(page.getByLabel("键名", {exact:true})).toBeDisabled();
  lookup.resolve();
  await expect(page.getByText("响应丢失")).toBeVisible();
  await expect(page.getByText(/待核对的提交/)).toBeVisible();
  await page.reload();
  await page.getByRole("button",{name:"产品物模型"}).click();
  await expect(page.getByText(/待核对的提交/)).toBeVisible();
  await page.getByRole("button",{name:"查看定义"}).click();
  await page.getByRole("button",{name:"载入定义"}).click();
  await page.getByLabel("产品 ID",{exact:true}).fill("zeta");
  await page.getByRole("button",{name:"发布下一版本"}).click();
  await expect(page.getByRole("status")).toContainText("物模型已发布");
  expect(submittedKey).toBe("temp");
  expect(attempts).toEqual([8, 8]);
  await expect.poll(() => pages.slice(2)).toEqual(["", "?product=zeta", "", ""]);
  await page.getByLabel("键名", {exact:true}).fill("changed");
  await page.getByRole("button",{name:"发布下一版本"}).click();
  await expect(page.getByText("版本已占用")).toBeVisible();
  expect(attempts).toEqual([8, 8, 9]);
  await page.evaluate(() => {
    const remove = Storage.prototype.removeItem;
    Storage.prototype.removeItem = function(key) {
      if (key.startsWith("fleet-attempts:")) throw Error("storage unavailable");
      remove.call(this, key);
    };
  });
  await page.getByRole("button",{name:"发布下一版本"}).click();
  await expect(page.getByRole("status")).toContainText("物模型已发布 · v10");
  await expect(page.getByText(/操作已成功，但未能清除本地请求标识/)).toBeVisible();
  await expect(page.getByText(/待核对的提交/)).toBeVisible();
  expect(attempts).toEqual([8, 8, 9, 10]);
  await expect(page.getByRole("button", {name:"查询原结果"})).toBeVisible();
  await expect(page.getByRole("button", {name:"已核对，清除标识"})).toBeVisible();
  const publish = page.getByRole("button", {name:"发布下一版本"});
  page.once("dialog", dialog => dialog.dismiss());
  await publish.click();
  await expect(page.getByText("已取消重新创建")).toBeVisible();
  expect(attempts).toHaveLength(4);
  page.once("dialog", dialog => dialog.accept());
  await publish.click();
  await expect(page.getByRole("status")).toContainText("物模型已发布 · v11");
  expect(attempts).toEqual([8, 8, 9, 10, 11]);
  await page.goto("./#/field/devices");
  await expect(page.getByRole("heading", {name:"设备管理"})).toBeVisible();
  await page.goto("./#/field/fleet");
  await page.getByRole("button",{name:"产品物模型"}).click();
  await expect(page.getByText("提交已成功", {exact:true})).toBeVisible();
  await expect(page.getByText("zeta v11")).toBeVisible();

  // The fallback is per login. A new login can still look up the durable
  // identity but must not inherit the previous session's in-memory marker.
  await page.getByRole("button", { name: "退出", exact: true }).click();
  await page.getByLabel("人员账号").fill("operator");
  await page.getByLabel("个人访问密钥").fill("example-only");
  await page.goto("./#/field/fleet");
  await page.getByRole("button", { name: "登录", exact: true }).click();
  await page.getByRole("button",{name:"产品物模型"}).click();
  await page.getByText(/待核对的提交/).click();
  await expect(page.getByText("zeta v11")).toBeVisible();
  await expect(page.getByText("提交已成功", {exact:true})).toHaveCount(0);
});

test("site edits stay locked until the saved registry revision is loaded", async ({ page }) => {
  const device = { deviceId: "meter", productId: "meter", lifecycle: "active", siteId: "north", modelVersion: 0, revision: 1 };
  const save = Promise.withResolvers<void>();
  const reload = Promise.withResolvers<void>();
  await page.route("**/console/api/**", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session")) return route.fulfill({json:{user:"operator",fleet:true,tenants:{field:{registerDevices:true,write:true}}}});
    if (path.endsWith("/devices")) return route.fulfill({json:{items:[device],next:""}});
    if (path.endsWith("/devices/meter")) {
      if (route.request().method() === "PATCH") {
        const { siteId, revision } = route.request().postDataJSON();
        expect(revision).toBe(device.revision);
        await save.promise;
        Object.assign(device, {siteId, revision:revision+1});
        return route.fulfill({status:204});
      }
      if (device.revision > 1) await reload.promise;
      return route.fulfill({json:device});
    }
    if (path.endsWith("/access")) return route.fulfill({json:{productId:"meter",protocol:"mqtt",revision:0}});
    return route.fulfill({json:{items:[],hasMore:false}});
  });
  await page.goto("./#/field/fleet/meter");
  const site = page.getByLabel("所属站点");
  const submit = page.getByRole("button",{name:"保存站点"});
  await site.fill("south");
  await submit.click();
  try {
    await expect(site).toBeDisabled();
    save.resolve();
    await expect.poll(() => device.siteId).toBe("south");
    await expect(site).toBeDisabled();
  } finally {
    save.resolve();
    reload.resolve();
  }
  await expect(site).toBeEnabled();
  await expect(site).toHaveValue("south");
  await site.fill("west");
  await submit.click();
  await expect.poll(() => device.siteId).toBe("west");
  await expect(site).toHaveValue("west");
});

test("refresh updates the selected device and keeps an edited site", async ({ page }) => {
  const device = { deviceId: "meter", productId: "meter", lifecycle: "active", siteId: "north", modelVersion: 0, revision: 1 };
  await page.route("**/console/api/**", route => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session")) return route.fulfill({json:{user:"operator",fleet:true,tenants:{field:{registerDevices:true,write:true}}}});
    if (path.endsWith("/devices")) return route.fulfill({json:{items:[device],next:""}});
    if (path.endsWith("/devices/meter") && route.request().method() === "PATCH") {
      expect(route.request().postDataJSON()).toEqual({siteId:"draft-site",revision:1});
      return route.fulfill({status:409, body:"台账已更新"});
    }
    if (path.endsWith("/devices/meter")) return route.fulfill({json: device});
    if (path.endsWith("/access")) return route.fulfill({json:{productId:"meter",protocol:"mqtt",revision:0}});
    if (path.endsWith("/shadow")) return route.fulfill({json:{version:0,desired:{},reported:{}}});
    return route.fulfill({json:{items:[],hasMore:false}});
  });
  await page.goto("./#/field/fleet/meter");
  await expect(page.getByRole("button",{name:"停用",exact:true})).toBeVisible();
  await page.getByLabel("所属站点").fill("draft-site");
  Object.assign(device,{lifecycle:"disabled",siteId:"south",revision:2});
  await page.getByRole("button",{name:"刷新",exact:true}).click();
  await expect(page.getByRole("row").filter({hasText:"meter"})).toContainText("south");
  await expect(page.getByRole("button",{name:"启用",exact:true})).toBeVisible();
  await expect(page.getByRole("button",{name:"保存期望配置"})).toHaveCount(0);
  await expect(page.getByLabel("所属站点")).toHaveValue("draft-site");
  await page.getByRole("button",{name:"保存站点"}).click();
  await expect(page.getByRole("alert")).toContainText("台账已更新");
  await expect(page.getByLabel("所属站点")).toHaveValue("draft-site");
  await page.getByRole("button",{name:"放弃草稿，使用最新台账"}).click();
  await expect(page.getByLabel("所属站点")).toHaveValue("south");
});

async function openPagedRule(page: Page) {
  const metric={key:"temp",label:"温度",unit:"℃",min:0,max:100};
  const model={id:"meter",label:"仪表",version:1,metrics:[metric],metricLabels:{temp:"温度"}};
  let lookups=0;
  let rule={id:"9007199254740993",productId:"meter",modelVersion:1,metric:"temp",direction:"above",threshold:60,durationSeconds:10};
  await page.route("**/console/api/**",route=>{
    const path=new URL(route.request().url()).pathname;
    if(path.endsWith("/session"))return route.fulfill({json:{user:"operator",fleet:true,tenants:{t:{write:true}}}});
    if(path.endsWith("/models"))return route.fulfill({json:{items:[model],hasMore:false}});
    if(path.endsWith("/versions/1"))return route.fulfill({json:model});
    if(path.endsWith("/rules")){
      if(route.request().method()==="POST"){
        const input=route.request().postDataJSON();
        expect(input.replacesId).toBe(rule.id);
        expect(input.durationSeconds).toBe(rule.durationSeconds);
        rule={...rule,id:"9007199254740994",threshold:input.threshold};
        return route.fulfill({status:204});
      }
      const query = new URL(route.request().url()).searchParams;
      if (query.has("metric")) lookups++;
      if (query.has("after") || query.has("metric")) return route.fulfill({json:{items:[rule],next:""}});
      return route.fulfill({json:{items:[{...rule,id:"3",metric:"offline"}],next:"3"}});
    }
    return route.fulfill({json:{items:[],next:""}});
  });
  await page.goto("./#/t/fleet");
  await page.getByRole("button",{name:"设备告警"}).click();
  const replace = page.getByRole("button", { name: "替换规则" });
  return {
    replace,
    lookups: () => lookups,
    replaceRemotely() { rule = { ...rule, id: "9007199254740995", threshold: 75 }; },
  };
}

test("off-page rule drafts survive refresh until explicit conflict resolution", async ({page})=>{
  const { replace, lookups, replaceRemotely } = await openPagedRule(page);
  const input = page.getByLabel("阈值");
  const refresh = page.getByRole("button", {name:"刷新", exact:true});
  await expect(input).toHaveValue("60");
  await input.fill("83");
  await refresh.click();
  await expect.poll(lookups).toBe(2);
  await expect(replace).toBeEnabled();
  await expect(input).toHaveValue("83");
  replaceRemotely();
  await refresh.click();
  await expect(page.getByText("规则已变更，请核对当前规则和草稿")).toBeVisible();
  await expect(input).toHaveValue("83");
  await expect(replace).toBeDisabled();
  await page.getByRole("button",{name:"使用最新规则"}).click();
  await expect(input).toHaveValue("75");
  await expect(replace).toBeEnabled();
});

test("replacing an alarm rule submits the displayed active revision", async ({page})=>{
  const { replace } = await openPagedRule(page);
  await page.getByLabel("阈值").fill("100");
  await expect(replace).toBeDisabled();
  await expect(page.getByRole("alert")).toContainText("必须小于 100");
  await page.getByLabel("方向").selectOption("below");
  await page.getByLabel("阈值").fill("0");
  await expect(replace).toBeDisabled();
  await expect(page.getByRole("alert")).toContainText("必须大于 0");
  await page.getByLabel("方向").selectOption("above");
  await page.getByLabel("阈值").fill("80");
  page.once("dialog",d=>d.accept());
  await page.getByRole("button",{name:"替换规则"}).click();
  await page.getByRole("button",{name:"加载更多规则"}).click();
  await expect(page.getByRole("row").filter({hasText:"高于 80"})).toContainText("仪表");
});

async function openShadowDraft(page: Page) {
  const device = {deviceId:"meter",productId:"meter",lifecycle:"active",siteId:"",modelVersion:0};
  let version = 1, seconds = 60;
  let offline = false;
  const writes: number[] = [];
  await page.route("**/console/api/**", route => {
    const path = new URL(route.request().url()).pathname;
    if(path.endsWith("/session")) return route.fulfill({json:{user:"operator",fleet:true,tenants:{t:{write:true}}}});
    if(path.endsWith("/devices")) return route.fulfill({json:{items:[device],next:""}});
    if(path.endsWith("/devices/meter")) return route.fulfill({json:device});
    if(path.endsWith("/access")) return route.fulfill({json:{productId:"meter",protocol:"mqtt",revision:0}});
    if(path.endsWith("/shadow")){
      if(route.request().method()==="PUT"){
        const body=route.request().postDataJSON();
        writes.push(body.version);
        if(body.version!==version)return route.fulfill({status:409,body:"配置版本冲突"});
        seconds=body.settings.reportIntervalSeconds;
        version++;
        return route.fulfill({status:204});
      }
      if (version > 1 && offline) return route.fulfill({status:503,body:"offline"});
      return route.fulfill({json:{version,desired:{reportIntervalSeconds:seconds},reported:{}}});
    }
    return route.fulfill({json:{items:[],hasMore:false}});
  });
  await page.goto("./#/t/fleet/meter");
  const period=page.getByLabel("上报周期（秒）");
  const save=page.getByRole("button",{name:"保存期望配置"});
  await expect(period).toHaveValue("60");
  return {
    period, save, writes,
    seconds: () => seconds,
    setOffline(value: boolean) { offline = value; },
    changeRemotely(value: number) { version++; seconds = value; },
  };
}

test("a committed shadow cannot be submitted again after failed refresh", async ({page}) => {
  const { period, save, writes, setOffline } = await openShadowDraft(page);
  setOffline(true);
  await period.fill("30");
  await save.click();
  await expect(page.getByRole("alert")).toContainText("提交成功，刷新失败");
  await expect(save).toBeDisabled();
  setOffline(false);
  await page.getByRole("button",{name:"刷新",exact:true}).click();
  await expect(page.getByText("v2 · 30 秒",{exact:true})).toBeVisible();
  await expect(save).toBeEnabled();
  await period.fill("45");
  await save.click();
  await expect(page.getByText("v3 · 45 秒",{exact:true})).toBeVisible();
  expect(writes).toEqual([1,2]);
});

test("shadow drafts keep the version on which editing began", async ({page}) => {
  const { period, save, writes, seconds, changeRemotely } = await openShadowDraft(page);
  await period.fill("30");
  changeRemotely(120);
  await page.getByRole("button",{name:"刷新",exact:true}).click();
  await expect(page.getByText("v2 · 120 秒", {exact:true})).toBeVisible();
  await expect(period).toHaveValue("30");
  await save.click();
  await expect.poll(()=>writes.length).toBe(1);
  expect(writes).toEqual([1]);
  await expect(page.getByText("配置版本冲突", {exact:true})).toBeVisible();
  expect(seconds()).toBe(120);
  await page.getByRole("button",{name:"使用最新期望配置"}).click();
  await expect(period).toHaveValue("120");
  await period.fill("45");
  await save.click();
  await expect(page.getByText("v3 · 45 秒",{exact:true})).toBeVisible();
  expect(writes).toEqual([1,2]);
});

test("device pages use only the applied site and product filters", async ({page}) => {
  const calls: string[][] = [];
  await page.route("**/console/api/**", async route => {
    const url = new URL(route.request().url());
    if (url.pathname.endsWith("/session")) return route.fulfill({json:{user:"operator",fleet:true,tenants:{field:{}}}});
    if (url.pathname.endsWith("/models")) return route.fulfill({json:{items:[],hasMore:false}});
    if (!url.pathname.endsWith("/devices")) throw Error("Unexpected route " + url.pathname);
    const site = url.searchParams.get("site") || "", product = url.searchParams.get("product") || "", after = url.searchParams.get("after") || "";
    calls.push([site,product,after]);
    const ids = site === "A" ? ["A-m","A-z"] : site === "B" ? ["B-a","B-z"] : [];
    const id = ids[after ? 1 : 0];
    await route.fulfill({json:{items:id?[{deviceId:id,productId:product,siteId:site,modelVersion:0,lifecycle:"active"}]:[],next:!after && id ? id : ""}});
  });
  await page.goto("./#/field/fleet");
  const filter = page.getByRole("button",{name:"筛选",exact:true});
  await page.getByPlaceholder("完整站点 ID").fill("A");
  await page.getByPlaceholder("全部或完整产品 ID").fill("meter");
  await filter.click();
  await expect(page.getByRole("button",{name:"A-m",exact:true})).toBeVisible();
  await page.getByPlaceholder("完整站点 ID").fill("B");
  await page.getByPlaceholder("全部或完整产品 ID").fill("sensor");
  await page.getByRole("button",{name:"加载更多",exact:true}).click();
  await expect(page.getByRole("button",{name:"A-z",exact:true})).toBeVisible();
  await filter.click();
  await expect(page.getByRole("button",{name:"B-a",exact:true})).toBeVisible();
  await expect(page.getByRole("button",{name:"A-m",exact:true})).toHaveCount(0);
  await page.getByRole("button",{name:"加载更多",exact:true}).click();
  await expect(page.getByRole("button",{name:"B-z",exact:true})).toBeVisible();
  expect(calls.slice(-4)).toEqual([["A","meter",""],["A","meter","A-m"],["B","sensor",""],["B","sensor","B-a"]]);
});

test("access and measurement history load and recover independently", async ({page}) => {
  const metric = {key:"temp", label:"温度", unit:"°C", min:0, max:100};
  const device = {deviceId:"meter", productId:"sensor", modelVersion:1, lifecycle:"active"};
  const voltage = {key:"voltage",label:"电压",unit:"V",min:0,max:600};
  let accessOK = false, historyOK = true;
  let accessReads = 0, historyReads = 0;
  await page.route("**/console/api/**", route => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session")) return route.fulfill({json:{user:"reader",fleet:true,tenants:{field:{}}}});
    if (path.endsWith("/models")) return route.fulfill({json:{items:[],hasMore:false}});
    if (path.endsWith("/devices")) return route.fulfill({json:{items:[device],next:""}});
    if (path.endsWith("/devices/meter")) return route.fulfill({json:device});
    if (path.endsWith("/versions/1")) return route.fulfill({json:{id:"sensor",version:1,label:"传感器",metrics:[metric,voltage]}});
    if (path.endsWith("/access")) {
      accessReads++;
      return accessOK ? route.fulfill({json:{productId:"sensor",protocol:"mqtt"}}) : route.fulfill({status:503,body:"access unavailable"});
    }
    if (path.endsWith("/history")) {
      historyReads++;
      const from = Date.parse(new URL(route.request().url()).searchParams.get("from")!);
      const points = [0,1,62,63].map(i => ({at:new Date(from+i*360000).toISOString(),value:i+17,samples:1}));
      return historyOK ? route.fulfill({json:{metric:route.request().url().includes("metric=voltage")?voltage:metric,points,bucketMs:360000}}) : route.fulfill({status:503,body:"history unavailable"});
    }
    if (path.endsWith("/shadow")) return route.fulfill({json:{version:1,desired:{},reported:{}}});
    if (path.endsWith("/insights/temp") || path.endsWith("/insights/voltage")) return route.fulfill({json:{profile:{revision:0},recent:[]}});
    throw Error("Unexpected route "+path);
  });
  await page.goto("./#/field/fleet/meter");
  const chart = page.getByRole("img",{name:"测点历史曲线，单位 °C"});
  const retryConfig = page.getByRole("button",{name:"重试接入配置"});
  await expect(chart).toBeVisible();
  await expect(chart.locator("polyline")).toHaveCount(2);
  await expect(chart.locator("rect")).toHaveCount(2);
  await expect(chart.locator("circle")).toHaveCount(4);
  await expect(page.getByText("阴影区域表示该时段无测点数据")).toBeVisible();
  await expect(retryConfig).toBeEnabled();
  await page.getByRole("button",{name:"刷新",exact:true}).click();
  await expect.poll(() => [accessReads, historyReads]).toEqual([2,2]);
  accessOK = true;
  await retryConfig.click();
  await expect(page.getByRole("heading",{name:"设备影子"})).toBeVisible();
  expect(historyReads).toBe(2);

  historyOK = false;
  await page.getByRole("button",{name:"刷新",exact:true}).click();
  const retryHistory = page.getByRole("button",{name:"重试历史查询"});
  await expect(retryHistory).toBeEnabled();
  await expect(page.getByRole("heading",{name:"设备影子"})).toBeVisible();
  const accessBeforeRetry = accessReads;
  historyOK = true;
  await retryHistory.click();
  await expect(chart).toBeVisible();
  expect(accessReads).toBe(accessBeforeRetry);
  const csv = page.getByRole("link", {name:"导出 CSV"});
  await page.getByRole("combobox", {name:"测点", exact:true}).selectOption("voltage");
  await expect(page.getByText("测点预测 · 温度")).toBeVisible();
  await expect(chart).toBeVisible();
  await expect(csv).toHaveAttribute("href", /metric=temp&/);
  await page.getByRole("button", {name:"查询", exact:true}).click();
  await expect(page.getByRole("img", {name:"测点历史曲线，单位 V"})).toBeVisible();
  await expect(csv).toHaveAttribute("href", /metric=voltage&/);
  await expect(page.getByText("测点预测 · 电压")).toBeVisible();
});

test("switching devices cancels old panel reads and preserves the new details", async ({ page }) => {
  const devices = ["first", "second"].map((deviceId) => ({
    deviceId,
    productId: "meter",
    modelVersion: 1,
    lifecycle: "active",
  }));
  const metric = { key: "temp", label: "温度", unit: "°C", min: 0, max: 100 };
  let release!: () => void;
  const hold = new Promise<void>((resolve) => {
    release = resolve;
  });
  let waiting = 0;
  await page.route("**/console/api/**", async (route) => {
    const path = new URL(route.request().url()).pathname;
    const json = (value: unknown) => route.fulfill({ json: value });
    if (path.endsWith("/session"))
      return json({ user: "operator", fleet: true, tenants: { t: { write: true } } });
    if (path.endsWith("/devices")) return json({ items: devices, next: "" });
    if (path.endsWith("/models")) return json({ items: [], hasMore: false });
    if (path.endsWith("/versions/1"))
      return json({ id: "meter", version: 1, label: "仪表", metrics: [metric] });
    if (path.endsWith("/insights/temp")) return json({ profile: { revision: 0 }, recent: [] });
    if (path.endsWith("/first/access") || path.endsWith("/first/history")) {
      waiting++;
      await hold;
      return route.fulfill({ status: 503, body: "first device unavailable" });
    }
    if (path.endsWith("/second/access")) return json({ productId: "meter", protocol: "mqtt" });
    if (path.endsWith("/second/shadow"))
      return json({ version: 2, desired: { reportIntervalSeconds: 90 }, reported: {} });
    if (path.endsWith("/second/history"))
      return json({ metric, bucketMs: 360000, points: [{ at: new Date().toISOString(), value: 17, samples: 1 }] });
    throw Error("Unexpected route " + path);
  });
  await page.goto("./#/t/fleet");
  try {
    await page.getByRole("button", { name: "first", exact: true }).click();
    await expect.poll(() => waiting).toBe(2);
    const cancelled = ["access", "history"].map((resource) =>
      page.waitForEvent("requestfailed", (r) => r.url().includes("/first/" + resource)),
    );
    await page.getByRole("button", { name: "second", exact: true }).click();
    await expect(page.getByText("v2 · 90 秒")).toBeVisible();
    const csv = page.getByRole("link", { name: "导出 CSV" });
    await expect(csv).toHaveAttribute("href", /devices\/second\/history/);
    release();
    for (const request of await Promise.all(cancelled))
      expect(request.failure()?.errorText).toContain("ABORTED");
    await expect(page.getByLabel("上报周期（秒）")).toHaveValue("90");
    await expect(csv).toBeVisible();
    await expect(page.getByRole("alert")).toHaveCount(0);
  } finally {
    release();
  }
});

test("unconfigured metrics have independent alarm defaults and bounds", async ({ page }) => {
  const model = { id: "sensor", version: 1, label: "传感器", metrics: [
    { key: "temp", label: "温度", unit: "℃", min: -40, max: 150 },
    { key: "humidity", label: "湿度", unit: "%", min: 0, max: 100 },
  ] };
  await page.route("**/console/api/**", route => {
    const path = new URL(route.request().url()).pathname;
    const json = (json: unknown) => route.fulfill({ json });
    if (path.endsWith("/session")) return json({ user: "tester", fleet: true, tenants: { t: { write: true } } });
    if (path.endsWith("/models")) return json({ items: [model], hasMore: false });
    if (path.endsWith("/versions/1")) return json(model);
    return json({ items: [], next: "" });
  });
  await page.goto("./#/t/fleet");
  await page.getByRole("button", { name: "设备告警" }).click();
  await page.getByLabel("阈值").fill("115");
  await page.getByLabel("方向").selectOption("below");
  await page.getByLabel("持续秒数").fill("90");
  await page.getByRole("combobox", { name: "条件" }).selectOption("humidity");
  await expect(page.getByLabel("阈值")).toHaveValue("0");
  await expect(page.getByLabel("阈值")).toHaveAttribute("min", "0");
  await expect(page.getByLabel("阈值")).toHaveAttribute("max", "100");
  await expect(page.getByLabel("方向")).toHaveValue("above");
  await expect(page.getByLabel("持续秒数")).toHaveValue("60");
});

test("device selection follows history and survives a reload", async ({page}) => {
  const items = ["A", "B %"].map(deviceId => ({ deviceId, productId:"meter", modelVersion:0, lifecycle:"active" }));
  await page.route("**/console/api/**", async route => {
    const path = decodeURIComponent(new URL(route.request().url()).pathname);
    if (path.endsWith("/session")) return route.fulfill({json:{ user:"operator",fleet:true,tenants:{t:{write:true}} }});
    const device = items.find(d => path.endsWith("/devices/"+d.deviceId));
    return route.fulfill({json: device ?? { items:path.endsWith("/devices") ? items : [], next:"" }});
  });
  await page.goto("./#/t/fleet/A");
  const heading = (name:string) => page.getByRole("heading",{name,exact:true});
  await expect(heading("A")).toBeVisible();
  await page.getByRole("button",{name:"B %",exact:true}).click();
  await expect(page).toHaveURL(/#\/t\/fleet\/B%20%25$/);
  await page.reload();
  await expect(heading("B %")).toBeVisible();
  await page.goBack();
  await expect(heading("A")).toBeVisible();
  await page.goForward();
  await expect(heading("B %")).toBeVisible();
  await page.getByRole("button",{name:"产品物模型"}).click();
  await page.reload();
  await expect(page.getByRole("button",{name:"产品物模型"})).toHaveAttribute("aria-pressed","true");
});

async function registryEditor(page: Page, { failReadback = false } = {}) {
  const device = {
    deviceId: "meter", productId: "p", modelVersion: 0, siteId: "north", lifecycle: "active", revision: 7,
  };
  const changes: Record<string, unknown>[] = [];
  await page.route("**/console/api/**", route => {
    const path = new URL(route.request().url()).pathname;
    const json = (json: unknown) => route.fulfill({ json });
    if (path.endsWith("/session"))
      return json({ user: "op", fleet: true, deviceAccess: true, tenants: { t: { registerDevices: true } } });
    if (path.endsWith("/devices")) return json({ items: [device] });
    if (path.endsWith("/devices/meter")) {
      if (route.request().method() === "PATCH") {
        const change = route.request().postDataJSON();
        changes.push(change);
        if (change.revision !== device.revision) return route.fulfill({ status: 409, body: "台账已更新" });
        if ("siteId" in change) device.siteId = change.siteId;
        device.revision++;
        return route.fulfill({ status: 204 });
      }
      if (failReadback && changes.length) return route.fulfill({ status: 503, body: "详情读取失败" });
      return json(device);
    }
    if (path.endsWith("/access")) return json({ productId: "p", protocol: "mqtt", revision: 0 });
    if (path.endsWith("/shadow")) return json({ version: 0, desired: {}, reported: {} });
    return json({ items: [] });
  });
  await page.goto("./#/t/fleet/meter");
  const site = page.getByLabel("所属站点");
  const key = page.getByLabel(/新设备密钥/);
  const save = page.getByRole("button", { name: "保存站点" });
  const rotate = page.getByRole("button", { name: "轮换密钥" });
  return { device, changes, site, key, save, rotate };
}

test("a confirmed registry edit advances the sibling draft even if detail refresh fails", async ({ page }) => {
  const { changes, site, key, save, rotate } = await registryEditor(page, { failReadback: true });
  await site.fill("south");
  await key.fill("first-test-secret");
  await save.click();
  await expect(page.getByRole("alert")).toContainText("详情读取失败");
  await expect(key).toHaveValue("first-test-secret");
  await rotate.click();
  await expect(save).toBeEnabled();
  expect(changes[1]).toEqual({ secret: "first-test-secret", revision: 8 });
  await expect(key).toHaveValue("");

  await site.fill("west");
  await key.fill("second-test-secret");
  await rotate.click();
  await expect(save).toBeEnabled();
  await expect(site).toHaveValue("west");
  await expect(page.getByText(/草稿仍基于旧版本/)).toHaveCount(0);
  await save.click();
  await expect(save).toBeEnabled();
  expect(changes[3]).toEqual({ siteId: "west", revision: 10 });
  await expect(page.getByRole("alert")).toContainText("详情读取失败");
});

test("a local save cannot rebase a secret draft across another operator's revision", async ({ page }) => {
  const { device, changes, site, key, save, rotate } = await registryEditor(page);
  await key.fill("first-test-secret");
  device.revision++;
  await page.getByRole("button", { name: "刷新", exact: true }).click();
  await expect(page.getByText(/密钥草稿仍基于旧版本/)).toBeVisible();
  await site.fill("south");
  await save.click();
  await expect(rotate).toBeEnabled();
  await rotate.click();
  await expect(page.getByRole("alert")).toContainText("台账已更新");
  expect(changes.map(c => c.revision)).toEqual([8, 7]);
  await expect(key).toHaveValue("first-test-secret");
});

test("registry drafts follow only confirmed local changes and retired access is read-only", async ({page})=>{
  const { device, changes, site, key, save, rotate } = await registryEditor(page);
  await site.fill("south");
  await key.fill("first-test-secret");
  await save.click();
  await expect(rotate).toBeEnabled();
  await expect(site).toHaveValue("south");
  await rotate.click();
  await site.fill("west");
  await key.fill("second-test-secret");
  await rotate.click();
  await expect(site).toHaveValue("west");
  await save.click();
  await expect.poll(()=>changes.map(c=>c.revision)).toEqual([7,8,9,10]);
  device.lifecycle="retired";
  device.revision++;
  await page.getByRole("button",{name:"刷新",exact:true}).click();
  await expect(page.getByText("设备已退役，接入配置只读。")).toBeVisible();
  await expect(page.getByRole("button",{name:"保存接入配置"})).toHaveCount(0);
  await page.goto("./#/t/devices/meter");
  await page.getByText("接入配置",{exact:true}).click();
  await expect(page.getByText("设备已退役，接入配置只读。")).toBeVisible();
  await expect(page.getByRole("button",{name:"保存接入配置"})).toHaveCount(0);
});

test("verified telemetry archives retain the tenant cursor and refresh from page one", async ({ page }) => {
  const firstAt = "2026-12-01T00:00:00Z";
  const entry = {firstAt, lastAt:firstAt, verifiedAt:firstAt, samples:"51", bytes:"2048"};
  const key = "field/2026/12/01/abc.jsonl.gz";
  await page.route("**/console/api/**", async route => {
    const url = new URL(route.request().url());
    if (url.pathname.endsWith("/session"))
      return route.fulfill({json:{user:"operator", fleet:true, tenants:{field:{}}}});
    if (url.pathname.endsWith("/field/fleet/archives")) {
      const after = url.searchParams.get("after");
      if (after) expect(after).toBe(key);
      return route.fulfill({json:after
        ? {items:[{...entry,key:"field/older.jsonl.gz"}],next:""}
        : {items:[{...entry,key}],next:key}});
    }
    return route.fulfill({json:{items:[],next:""}});
  });
  await page.goto("./#/field/fleet?tab=archives");
  await expect(page.getByText(key)).toBeVisible();
  await page.getByRole("button",{name:"加载更多",exact:true}).click();
  await expect(page.getByText("field/older.jsonl.gz")).toBeVisible();
  await expect(page.getByText(key)).toBeVisible();
  await page.getByRole("button",{name:"刷新",exact:true}).click();
  await expect(page.getByText("field/older.jsonl.gz")).toHaveCount(0);
  await expect(page.getByText(key)).toBeVisible();
});
