import { expect, test } from "@playwright/test";

test("vehicle report and trip question use the selected device and current inputs", async ({
  page,
}, testInfo) => {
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
  const at = "2025-05-15T15:00:00+08:00";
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
  await page.clock.setFixedTime(new Date(at));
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
      return reply({ metric: metrics[0], points: [] });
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
      expect(input.date).toBe("2025-05-15");
      expect(input.timeZone).toBe("Asia/Shanghai");
      const evidence = {
        ...report,
        estimate: input.plannedKm == null ? undefined : estimate,
      };
      if (path.endsWith("/report")) return reply(evidence);
      expect(input.plannedKm).toBe(100);
      expect(input.question).toBe("下一趟出发前需要补能吗？");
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
  await expect(panel.getByText("当日无读数")).toBeVisible();
  await panel.getByLabel("下次行程（km）").fill("100");
  await panel.getByRole("button", { name: "查看车辆日报" }).click();
  await expect(panel.getByText("15%", { exact: true })).toBeVisible();
  await panel.getByLabel("向 AI 询问这辆车").fill("下一趟出发前需要补能吗？");
  await panel.getByRole("button", { name: "询问车辆助手" }).click();
  await expect(panel.getByText(/^建议出发前补能。/)).toBeVisible();
  await panel.screenshot({
    path: testInfo.outputPath("vehicle-assistant.png"),
  });
  await panel.getByLabel("下次行程（km）").fill("20");
  await expect(panel.getByText(/^建议出发前补能。/)).toHaveCount(0);
});
