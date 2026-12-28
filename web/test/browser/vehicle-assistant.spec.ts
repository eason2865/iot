import { expect, test, type Page } from "@playwright/test";

const at = "2025-05-15T15:00:00+08:00";

async function openVehicle(page: Page) {
  const calls: { path: string; date: string; timeZone: string; plannedKm?: number; question?: string }[] = [];
  const device = {
    deviceId: "EV-017",
    productId: "connected-vehicle",
    siteId: "depot",
    modelVersion: 1,
    lifecycle: "active",
  };
  const metrics = [
    { key: "speedKmh", label: "车速", unit: "km/h", min: 0, max: 400 },
    { key: "odometerKm", label: "累计里程", unit: "km", min: 0, max: 1e8 },
    {
      key: "tractionBatterySocPct",
      label: "动力电池电量",
      unit: "%",
      min: 0,
      max: 100,
    },
    { key: "fuelLevelPct", label: "燃油余量", unit: "%", min: 0, max: 100 },
  ];
  const model = {
    id: device.productId,
    version: 1,
    label: "车联网终端",
    metrics,
  };
  const report = {
    observedKm: 36,
    odometerResets: 0,
    odometerGaps: 0,
    socGaps: 0,
    socCoveredMinutes: 60,
    lowSocMinutes: 0,
    lowSocEpisodes: 0,
    alarms: [],
    moreAlarms: false,
    chatEnabled: true,
    metrics: {
      speedKmh: { samples: 13, minimum: 0, maximum: 65, last: 0, lastAt: at },
      odometerKm: {
        samples: 13,
        minimum: 1200,
        maximum: 1236,
        last: 1236,
        lastAt: at,
      },
      tractionBatterySocPct: {
        samples: 13,
        minimum: 40,
        maximum: 49,
        last: 40,
        lastAt: at,
      },
    },
  };
  const estimate = {
    plannedKm: 100,
    historyKm: 140,
    startingSoc: 40,
    startingAt: at,
    finishPct: 15,
    belowReserve: true,
  };
  await page.route("**/console/api/**", async (route) => {
    const path = new URL(route.request().url()).pathname;
    const reply = (json: unknown) => route.fulfill({ json });
    if (path.endsWith("/session"))
      return reply({
        fleet: true,
        user: "tester",
        tenants: { field: { write: true } },
      });
    if (path.endsWith("/models"))
      return reply({
        items: [
          {
            ...model,
            metricLabels: Object.fromEntries(
              metrics.map((m) => [m.key, m.label]),
            ),
          },
        ],
        hasMore: false,
      });
    if (path.endsWith("/devices")) return reply({ items: [device], next: "" });
    if (path.endsWith("/versions/1")) return reply(model);
    if (path.endsWith("/access"))
      return reply({ productId: model.id, protocol: "modbus-tcp" });
    if (path.endsWith("/history"))
      return reply({ metric: metrics[0], bucketMs: 360000, points: [] });
    if (path.endsWith("/insights/speedKmh"))
      return reply({
        profile: {
          revision: 0,
          intervalMinutes: 15,
          timeZone: "Asia/Shanghai",
          provider: "local",
        },
        recent: [],
      });
    if (path.includes("/EV-017/vehicle/")) {
      const input = route.request().postDataJSON();
      calls.push({ ...input, path: path.split("/").pop()! });
      const evidence = {
        ...report,
        estimate: input.plannedKm == null ? undefined : estimate,
      };
      if (path.endsWith("/report")) return reply(evidence);
      return reply({
        evidence,
        answer:
          "建议出发前补能。按近 7 天的耗电估算，行驶 100 km 后剩余约 15%，低于 20% 的备用电量。",
      });
    }
    throw Error("unexpected route " + path);
  });
  await page.goto("./#/field/fleet");
  await page.getByRole("button", { name: device.deviceId }).click();
  const panel = page.getByRole("region", { name: "车辆助手" });
  await expect(panel.getByText("观测里程 36 km")).toBeVisible();
  return { panel, calls };
}

test("vehicle report and trip question use the selected device and current inputs", async ({
  page,
}, testInfo) => {
  await page.clock.setFixedTime(new Date(at));
  const { panel, calls } = await openVehicle(page);
  await expect(panel.getByText("当日无读数")).toBeVisible();
  await panel.getByLabel("下次行程（km）").fill("100");
  await panel.getByRole("button", { name: "查看车辆日报" }).click();
  await expect(panel.getByText("15%", { exact: true })).toBeVisible();
  await panel.getByLabel("向 AI 询问这辆车").fill("下一趟出发前需要补能吗？");
  await panel.getByRole("button", { name: "询问车辆助手" }).click();
  await expect(panel.getByText(/^建议出发前补能。/)).toBeVisible();
  expect(calls).toHaveLength(3);
  for (const call of calls) expect(call).toMatchObject({ date: "2025-05-15", timeZone: "Asia/Shanghai" });
  expect(calls[2]).toMatchObject({ path: "questions", plannedKm: 100, question: "下一趟出发前需要补能吗？" });
  await panel.screenshot({
    path: testInfo.outputPath("vehicle-assistant.png"),
  });
  await panel.getByLabel("下次行程（km）").fill("20");
  await expect(panel.getByText(/^建议出发前补能。/)).toHaveCount(0);
});

const beforeMidnight = new Date("2025-05-15T23:59:00+08:00");
const afterMidnight = new Date("2025-05-16T00:01:00+08:00");

test("vehicle report and questions follow the selected zone across midnight", async ({ page }) => {
  await page.clock.install({ time: beforeMidnight });
  const { panel, calls } = await openVehicle(page);
  const date = panel.getByLabel("日报日期");
  await expect(date).toHaveValue("2025-05-15");
  await panel.getByLabel("向 AI 询问这辆车").fill("今天行驶了多远？");
  await page.clock.fastForward(120_000);
  await expect(date).toHaveValue("2025-05-16");
  await expect(date).toHaveAttribute("max", "2025-05-16");
  await expect(panel.getByText("观测里程 36 km")).toHaveCount(0);
  await expect(panel.getByLabel("向 AI 询问这辆车")).toHaveValue("今天行驶了多远？");
  await panel.getByRole("button", { name: "查看车辆日报" }).click();
  await expect(panel.getByText("观测里程 36 km")).toBeVisible();
  await panel.getByRole("button", { name: "询问车辆助手" }).click();
  await expect(panel.getByText(/^建议出发前补能。/)).toBeVisible();
  expect(calls.at(-2)).toMatchObject({ path: "report", date: "2025-05-16" });
  expect(calls.at(-1)).toMatchObject({ path: "questions", date: "2025-05-16" });
});

test("vehicle question checks the day even if the midnight timer is delayed", async ({ page }) => {
  await page.clock.install({ time: beforeMidnight });
  const { panel, calls } = await openVehicle(page);
  await panel.getByLabel("向 AI 询问这辆车").fill("今天行驶了多远？");
  await page.clock.setSystemTime(afterMidnight);
  await panel.getByRole("button", { name: "询问车辆助手" }).click();
  await expect(panel.getByText(/^建议出发前补能。/)).toBeVisible();
  expect(calls.at(-1)).toMatchObject({ path: "questions", date: "2025-05-16" });
});

test("a manual report date stays fixed when the selected zone catches up after sleep", async ({ page }) => {
  await page.clock.install({ time: beforeMidnight });
  const { panel, calls } = await openVehicle(page);
  const date = panel.getByLabel("日报日期");
  await date.fill("2025-05-14");
  await panel.getByLabel("日报时区").selectOption("America/Los_Angeles");
  await page.clock.setSystemTime(new Date("2025-05-16T00:01:00-07:00"));
  await page.evaluate(() => window.dispatchEvent(new Event("focus")));
  await expect(date).toHaveAttribute("max", "2025-05-16");
  await expect(date).toHaveValue("2025-05-14");
  await panel.getByRole("button", { name: "查看车辆日报" }).click();
  await expect(panel.getByText("观测里程 36 km")).toBeVisible();
  expect(calls.at(-1)).toMatchObject({ path: "report", date: "2025-05-14", timeZone: "America/Los_Angeles" });
});

test("a question answered after midnight cannot restore yesterday's evidence", async ({ page }) => {
  await page.clock.install({ time: beforeMidnight });
  const { panel, calls } = await openVehicle(page);
  await page.route("**/vehicle/questions", async (route) => {
    await page.clock.fastForward(120_000);
    await route.fallback();
  }, { times: 1 });
  await panel.getByLabel("向 AI 询问这辆车").fill("今天行驶了多远？");
  const ask = panel.getByRole("button", { name: "询问车辆助手" });
  await ask.click();
  await expect(panel.getByLabel("日报日期")).toHaveValue("2025-05-16");
  await expect(ask).toBeEnabled();
  expect(calls.at(-1)).toMatchObject({ path: "questions", date: "2025-05-15" });
  await expect(panel.getByText("观测里程 36 km")).toHaveCount(0);
  await expect(panel.getByText(/^建议出发前补能。/)).toHaveCount(0);
  await ask.click();
  await expect(panel.getByText(/^建议出发前补能。/)).toBeVisible();
  expect(calls.at(-1)).toMatchObject({ path: "questions", date: "2025-05-16" });
});
