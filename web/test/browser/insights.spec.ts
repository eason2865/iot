import { expect, test } from "@playwright/test";
import { newStorage, type Profile, type Run } from "../../src/features/fleet/insights";

test("a new vehicle terminal can be configured, forecast and reviewed from its bound model", async ({
  page,
}) => {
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
    revision: 0,
    provider: "local",
    intervalMinutes: 15,
    utcOffsetMinutes: 480,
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
      return route.fulfill({ json: { metric: field, points: [] } });
    if (path.endsWith("/insights/speedKmh")) {
      if (route.request().method() === "PUT") {
        profile = { ...route.request().postDataJSON(), revision: 1 };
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
      expect(input.revision).toBe(1);
      expect(input.scenario).toEqual({});
      expect(input.date).toBe("2025-05-15");
      const values = Array.from({ length: 24 }, (_, i) => 5 + i);
      run = {
        summary: {
          date: input.date,
          id: input.id,
          createdAt: new Date().toISOString(),
        },
        start: "2025-05-15T00:00:00+08:00",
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
