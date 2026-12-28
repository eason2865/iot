import { expect, test, type Page } from "@playwright/test";
import { newStorage, type Profile, type Run } from "../../src/features/fleet/insights";

async function openForecast(page: Page, expectedDate: string, revision = 0) {
  const field = {
    key: "speedKmh",
    label: "车速",
    unit: "km/h",
    min: 0,
    max: 300,
  };
  const terminal = {
    deviceId: "terminal-b",
    siteId: "site-b",
    productId: "custom-terminal",
    modelVersion: 1,
    lifecycle: "active",
  };
  const model = {
    id: terminal.productId,
    label: "车载终端",
    version: 1,
    metrics: [field],
  };
  let profile: Profile = {
    revision,
    provider: "local",
    intervalMinutes: 15,
    timeZone: "Asia/Shanghai",
  };
  let run: Run | undefined;
  await page.route("**/console/api/**", async (route) => {
    const url = new URL(route.request().url()),
      path = url.pathname.split("/fleet/").pop()!;
    if (url.pathname.endsWith("/session"))
      return route.fulfill({
        json: {
          fleet: true,
          user: "tester",
          tenants: { field: { write: true } },
        },
      });
    if (url.pathname.endsWith("/access"))
      return route.fulfill({
        json: { productId: model.id, protocol: "modbus-tcp" },
      });
    if (path === "devices")
      return route.fulfill({ json: { items: [terminal], next: "" } });
    if (path === "models")
      return route.fulfill({
        json: {
          items: [{ ...model, metricLabels: { speedKmh: field.label } }],
          hasMore: false,
        },
      });
    if (path.endsWith("/versions/1")) return route.fulfill({ json: model });
    if (path.endsWith("/history"))
      return route.fulfill({ json: { metric: field, bucketMs: 360000, points: [] } });
    if (path.endsWith("/insights/speedKmh")) {
      if (route.request().method() === "PUT") {
        profile = { ...route.request().postDataJSON(), revision: profile.revision + 1 };
        return route.fulfill({ json: profile });
      }
      return route.fulfill({
        json: {
          profile,
          recent: run ? [run.summary] : [],
          externalEnabled: false,
          chatEnabled: false,
        },
      });
    }
    if (path.endsWith("/runs")) {
      const input = route.request().postDataJSON();
      expect(input.revision).toBe(profile.revision);
      expect(input.scenario).toEqual({});
      expect(input.date).toBe(expectedDate);
      const values = Array.from({ length: 1440 / profile.intervalMinutes }, (_, i) => 5 + i);
      run = {
        summary: {
          date: input.date,
          id: input.id,
          createdAt: new Date().toISOString(),
        },
        start: expectedDate + (profile.timeZone === "America/Los_Angeles" ? "T00:00:00-08:00" : "T00:00:00+08:00"),
        model: "local-daytype-v1",
        profile,
        unit: "km/h",
        forecast: values,
        baselineForecast: values,
        scenario: {},
        powerKw: [],
        fixedPowerKw: [],
        socPct: [],
        estimatedGain: 0,
      };
      return route.fulfill({ json: run });
    }
    if (run && path.endsWith("/runs/" + run.summary.id))
      return route.fulfill({ json: {
        ...run, model: "old-storage-run", profile: { ...profile, revision: 0, storage: newStorage() },
        scenario: { shutdownHour: 12, reservePct: 30 },
        powerKw: Array(24).fill(0), fixedPowerKw: Array(24).fill(0), socPct: Array(24).fill(40),
      } });
    if (path.endsWith("/review"))
      return route.fulfill({
        json: {
          actual: run!.forecast,
          mae: 0,
          baselineMae: 1,
          planCost: 0,
          fixedCost: 0,
        },
      });
    throw Error("unexpected route " + path);
  });
  await page.goto("./#/field/fleet");
  await page.getByRole("button", { name: "terminal-b", exact: true }).click();
  await page.getByText("测点预测 · 车速").click();
  return () => profile;
}

for (const [browser, site, tomorrow] of [
  ["Asia/Shanghai", "America/Los_Angeles", "2026-12-16"],
  ["America/Los_Angeles", "Asia/Shanghai", "2026-12-17"],
]) {
  test.describe(`forecast from ${browser}`, () => {
    test.use({ timezoneId: browser });
    test(`a new profile targets tomorrow in ${site}`, async ({ page }) => {
      await page.clock.setFixedTime(new Date("2026-12-16T04:00:00Z"));
      const saved = await openForecast(page, tomorrow);
      const zone = page.getByLabel("站点时区");
      await expect(zone).toHaveValue(browser);
      await zone.selectOption(site);
      await page.getByRole("button", { name: "保存配置" }).click();
      const date = page.getByLabel("站点目标日期");
      await expect(date).toHaveValue(tomorrow);
      await expect(date).toHaveAttribute("max", tomorrow);
      expect(saved().timeZone).toBe(site);
      await page.getByRole("button", { name: "生成预测" }).click();
      await expect(page.getByRole("heading", { name: tomorrow + " · 车速预测" })).toBeVisible();
    });
  });
}

test.describe("site midnight while the forecast stays open", () => {
  // The operator is still on Dec 16 when the Shanghai site crosses midnight.
  test.use({ timezoneId: "America/Los_Angeles" });
  const before = new Date("2026-12-16T15:59:00Z");
  const after = new Date("2026-12-16T16:01:00Z");

  for (const wake of ["timer", "focus"]) {
    test(`review becomes available at the end of the site day via ${wake}`, async ({ page }) => {
      await page.clock.install({ time: before });
      await openForecast(page, "2026-12-16", 1);
      await page.getByLabel("站点目标日期").fill("2026-12-16");
      await page.getByRole("button", { name: "生成预测" }).click();
      const review = page.getByRole("button", { name: "按目标日实测复盘" });
      await expect(review).toBeDisabled();
      if (wake === "timer") await page.clock.fastForward(120_000);
      else {
        await page.clock.setSystemTime(after);
        await page.evaluate(() => window.dispatchEvent(new Event("focus")));
      }
      await expect(review).toBeEnabled();
    });
  }

  test("the default and maximum roll forward and the request uses the new site day", async ({ page }) => {
    await page.clock.install({ time: before });
    await openForecast(page, "2026-12-18", 1);
    const target = page.getByLabel("站点目标日期");
    await expect(target).toHaveValue("2026-12-17");
    await page.clock.fastForward(120_000);
    await expect(target).toHaveValue("2026-12-18");
    await expect(target).toHaveAttribute("max", "2026-12-18");
    await page.getByRole("button", { name: "生成预测" }).click();
    await expect(page.getByRole("heading", { name: "2026-12-18 · 车速预测" })).toBeVisible();
  });

  test("focus catches up after sleep without changing an explicit date", async ({ page }) => {
    await page.clock.install({ time: before });
    await openForecast(page, "2026-12-14", 1);
    const target = page.getByLabel("站点目标日期");
    await expect(target).toHaveValue("2026-12-17");
    await page.clock.setSystemTime(after);
    await page.evaluate(() => window.dispatchEvent(new Event("focus")));
    await expect(target).toHaveValue("2026-12-18");
    await target.fill("2026-12-14");
    await page.clock.setSystemTime(new Date("2026-12-17T16:01:00Z"));
    await page.evaluate(() => window.dispatchEvent(new Event("focus")));
    await expect(target).toHaveAttribute("max", "2026-12-19");
    await expect(target).toHaveValue("2026-12-14");
    await page.getByRole("button", { name: "生成预测" }).click();
    await expect(page.getByRole("heading", { name: "2026-12-14 · 车速预测" })).toBeVisible();
  });

  test("a delayed timer cannot submit yesterday's default", async ({ page }) => {
    await page.clock.install({ time: before });
    await openForecast(page, "2026-12-18", 1);
    await expect(page.getByLabel("站点目标日期")).toHaveValue("2026-12-17");
    await page.clock.setSystemTime(after);
    await page.getByRole("button", { name: "生成预测" }).click();
    await expect(page.getByRole("heading", { name: "2026-12-18 · 车速预测" })).toBeVisible();
  });
});

test("editing a saved site zone follows the default until a date is chosen explicitly", async ({ page }) => {
  await page.clock.setFixedTime(new Date("2026-12-16T04:00:00Z"));
  await openForecast(page, "2026-12-14", 1);
  const date = page.getByLabel("站点目标日期");
  const zone = page.getByLabel("站点时区");
  await expect(date).toHaveValue("2026-12-17");
  await zone.selectOption("America/Los_Angeles");
  await expect(date).toHaveValue("2026-12-16");
  await page.getByRole("button", { name: "保存配置" }).click();
  await expect(zone).toBeEnabled();
  await date.fill("2026-12-14");
  await zone.selectOption("Asia/Shanghai");
  await page.getByRole("button", { name: "保存配置" }).click();
  await expect(date).toHaveValue("2026-12-14");
  await page.getByRole("button", { name: "生成预测" }).click();
  await expect(page.getByRole("heading", { name: "2026-12-14 · 车速预测" })).toBeVisible();
});

test("a new vehicle terminal can be configured, forecast and reviewed from its bound model", async ({
  page,
}) => {
  await openForecast(page, "2025-05-15");
  await page.getByLabel("时段长度").selectOption("60");
  await page.getByRole("button", { name: "保存配置" }).click();
  await page.getByLabel("站点目标日期").fill("2025-05-15");
  await page.getByRole("button", { name: "生成预测" }).click();
  await expect(
    page.getByRole("heading", { name: "2025-05-15 · 车速预测" }),
  ).toBeVisible();
  await expect(page.getByText("启用储能计划")).toHaveCount(0);
  await page.getByRole("button", { name: "按目标日实测复盘" }).click();
  await expect(page.getByText(/平均绝对误差 0/)).toBeVisible();

  // Opening a historical storage plan must not change the active forecast draft.
  await page.getByLabel("最近记录").selectOption("");
  await page.getByLabel("最近记录").selectOption({ index: 1 });
  await expect(page.getByText(/old-storage-run/)).toBeVisible();
  await page.getByRole("button", { name: "生成预测" }).click();
  await expect(page.getByText(/local-daytype-v1/)).toBeVisible();
});

test("a profile conflict keeps the draft until the user adopts the latest revision", async ({page}) => {
  const device = {deviceId:"d",productId:"p",modelVersion:1,siteId:"s",lifecycle:"active"};
  const metric = {key:"v",label:"电压",unit:"V",min:0,max:500};
  const profile = {revision:1,provider:"local",intervalMinutes:15,timeZone:"Asia/Shanghai"};
  const revisions: number[] = [];
  await page.route("**/console/api/**", route => {
    const path = new URL(route.request().url()).pathname;
    const json = (json:unknown) => route.fulfill({json});
    if (path.endsWith("/session")) return json({user:"op",fleet:true,tenants:{t:{write:true}}});
    if (path.endsWith("/devices")) return json({items:[device], next:""});
    if (path.endsWith("/devices/d")) return json(device);
    if (path.endsWith("/versions/1")) return json({id:"p",version:1,metrics:[metric]});
    if (path.endsWith("/history")) return json({metric,bucketMs:360000,points:[]});
    if (path.endsWith("/access")) return json({productId:"p",protocol:"modbus-tcp"});
    if (path.endsWith("/insights/v")) {
      if (route.request().method()==="PUT") {
        const body=route.request().postDataJSON();
        revisions.push(body.revision);
        if (body.revision!==profile.revision) return route.fulfill({status:409,body:"预测配置冲突"});
        Object.assign(profile,body,{revision:profile.revision+1});
        return json(profile);
      }
      if (profile.revision===3) return route.fulfill({status:503,body:"读取暂时失败"});
      return json({profile,recent:[]});
    }
    return json({items:[]});
  });
  await page.goto("./#/t/fleet/d");
  await page.getByText("测点预测 · 电压").click();
  const interval = page.getByLabel("时段长度");
  await interval.selectOption("60");
  profile.revision=2;
  const save=page.getByRole("button",{name:"保存配置",exact:true});
  await save.click();
  await expect(page.getByText("预测配置冲突")).toBeVisible();
  await page.getByRole("button",{name:"刷新",exact:true}).click();
  await expect(page.getByText(/草稿基于 v1/)).toBeVisible();
  await expect(interval).toHaveValue("60");
  await expect(save).toBeDisabled();
  await page.getByRole("button",{name:"放弃草稿，使用最新预测配置"}).click();
  await expect(interval).toHaveValue("15");
  await interval.selectOption("60");
  await save.click();
  await expect(page.getByText("读取暂时失败")).toBeVisible();
  await interval.selectOption("15");
  await save.click();
  await expect.poll(()=>revisions).toEqual([1,2,3]);
});
