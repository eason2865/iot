import { expect, test } from "@playwright/test";

test("confirming and refreshing an older alarm keeps the loaded page and its notes", async ({ page }) => {
  const rule = {id: 1, productId: "meter", modelVersion: 1, metric: "offline", durationSeconds: 5};
  const alarm = (id: number) => ({id, deviceId: "meter-" + id, rule, openedAt: "2026-12-01T00:00:00Z"});
  const older = {...alarm(1), retiredAt: "2026-12-01T00:30:00Z", confirmedBy: "", confirmedAt: "", note: ""};
  await page.route("**/console/api/**", async route => {
    const url = new URL(route.request().url());
    const path = url.pathname.split("/fleet/").pop();
    if (url.pathname.endsWith("/session"))
      return route.fulfill({json:{user:"operator", fleet:true, tenants:{field:{write:true}}}});
    switch (path) {
      case "devices": case "webhook-failures": return route.fulfill({json:{items:[], next:""}});
      case "models": return route.fulfill({json:{items:[],hasMore:false}});
      case "rules": return route.fulfill({json:[rule]});
      case "alarms": return route.fulfill({json:url.searchParams.get("before")==="2"
        ? {items:[older],next:0} : {items:Array.from({length:50}, (_,i)=>alarm(51-i)),next:2}});
      case "alarms/1/confirmation":
        expect(route.request().method()).toBe("POST");
        Object.assign(older, {confirmedBy:"shift-lead",confirmedAt:"2026-12-01T01:00:00Z",note:route.request().postDataJSON().note});
        return route.fulfill({status:204});
      case "alarms/1": return route.fulfill({json:older});
      default: throw Error("Unexpected route " + path);
    }
  });
  await page.goto("./#/field/fleet");
  await page.getByRole("button",{name:"设备告警"}).click();
  await page.getByRole("button",{name:"加载更多",exact:true}).click();
  const row = page.getByRole("row").filter({has:page.getByRole("button",{name:"设备离线 · #1",exact:true})});
  await expect(row).toContainText("因退役关闭");
  await row.getByRole("button").click();
  await page.getByLabel("处理记录").fill("已联系现场");
  await page.getByRole("button",{name:"确认告警"}).click();
  await expect(row).toContainText("已确认");
  const refresh = page.waitForResponse(r => r.url().endsWith("/alarms/1"));
  await page.getByRole("button",{name:"刷新",exact:true}).click();
  await refresh;
  await expect(row).toContainText("已确认");
  await expect(page.getByText("shift-lead",{exact:false})).toBeVisible();
  await expect(page.getByText("已联系现场",{exact:true})).toBeVisible();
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
