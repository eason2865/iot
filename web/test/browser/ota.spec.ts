import { expect, test, type Page } from "@playwright/test";
import { createHash } from "node:crypto";

test("signed firmware selection preserves batch order and refreshes inventory",
  ({ page }) => exerciseRollout(page, false));
test("a failed inventory refresh after OTA creation can be retried without resubmitting",
  ({ page }) => exerciseRollout(page, true));

async function exerciseRollout(page: Page, failRefresh: boolean) {
  let inventoryReads = 0;
  const bytes = Buffer.from("test firmware");
  const sha256 = createHash("sha256").update(bytes).digest("hex");
  const manifest = {
    product: "field-gateway",
    hardware: "T1",
    fromVersion: "1",
    version: "2",
    size: String(bytes.length),
    sha256,
    url: "https://artifacts.test/firmware/field/field-gateway/T1/2/t1.bin",
    signature: "fixture",
  };
  const releases = [
    { id: "gateway", firmware: manifest },
    { id: "storage", firmware: { ...manifest, product: "energy-storage" } },
  ];
  const devices = ["gateway-a", "gateway-b", "battery", "other-hardware"].map(
    (device) => ({
      device,
      version: "1",
      hardware: device === "other-hardware" ? "T2" : "T1",
      product: device === "battery" ? "energy-storage" : "field-gateway",
    }),
  );
  let job = {
    id: "",
    product: "field-gateway",
    version: "2",
    status: "running",
    batch: 1,
    revision: 1,
    createdAt: "2026-12-08T09:00:00Z",
    firmwareId: "gateway",
  };
  let uploaded = false;
  let resumeUpload!: () => void;
  const pendingUpload = new Promise<void>((resolve) => { resumeUpload = resolve; });
  await page.route("https://artifacts.test/iot-firmware/field/field-gateway/T1/2/t1.bin?put=yes", async (route) => {
    expect(route.request().method()).toBe("PUT");
    expect(route.request().postDataBuffer()).toEqual(bytes);
    expect(route.request().headers()["if-none-match"]).toBe("*");
    expect(route.request().headers()["x-amz-checksum-sha256"]).toBe(
      Buffer.from(sha256, "hex").toString("base64"),
    );
    await pendingUpload;
    uploaded = true;
    return route.fulfill({
      status: 200,
      headers: { "Access-Control-Allow-Origin": "*" },
    });
  });
  await page.route("**/console/api/**", async (route) => {
    const req = route.request(),
      path = new URL(req.url()).pathname;
    if (path.endsWith("/session"))
      return route.fulfill({
        json: {
          user: "operator",
          fleet: true,
          otaUploadOrigin: "https://artifacts.test",
          tenants: { field: { write: true, registerDevices: true } },
        },
      });
    if (path.endsWith("/models"))
      return route.fulfill({ json: { items: [{ id: "field-gateway", label: "现场网关", version: 2, supportsOta: true, metricLabels: {} }], hasMore: false } });
    if (path.endsWith("/devices"))
      return route.fulfill({ json: { items: [], next: "" } });
    if (path.endsWith("/uploads") && req.method() === "POST") {
      expect(req.postDataJSON()).toEqual(manifest);
      return route.fulfill({ json: { url: "https://artifacts.test/iot-firmware/field/field-gateway/T1/2/t1.bin?put=yes" } });
    }
    if (path.endsWith("/firmware") && req.method() === "POST") {
      expect(uploaded).toBe(true);
      expect(req.postDataJSON()).toEqual(manifest);
      return route.fulfill({ status: 204 });
    }
    if (path.endsWith("/firmware"))
      return route.fulfill({ json: { items: releases, next: "" } });
    if (path.endsWith("/inventory")) {
      const q = new URL(req.url()).searchParams;
      expect(["gateway", "storage"]).toContain(q.get("firmwareId"));
      if (q.get("firmwareId") === "storage")
        return route.fulfill({ json: { items: [devices[2]], next: "" } });
      if (job.id) {
        inventoryReads++;
        if (failRefresh && inventoryReads === 1) return route.fulfill({status:503,body:"inventory offline"});
        expect(q.get("after")).toBe("");
        expect(q.get("devicePrefix")).toBe("gateway-a");
        return route.fulfill({ json: { items: [], next: "" } });
      }
      if (q.get("devicePrefix") === "gateway-a")
        return route.fulfill({ json: { items: [devices[0]], next: "" } });
      return route.fulfill({
        json: q.get("after") === "gateway-a"
          ? { items: [devices[1]], next: "" }
          : { items: [devices[0]], next: "gateway-a" },
      });
    }
    if (path.endsWith("/jobs") && req.method() === "POST") {
      const spec = req.postDataJSON();
      expect(spec).toMatchObject({
        devices: ["gateway-b", "gateway-a"],
        firmwareId: "gateway",
        batchSize: 1,
        failureLimit: 1,
      });
      job.id = spec.id;
      return route.fulfill({ status: 204 });
    }
    if (path.endsWith("/jobs"))
      return route.fulfill({ json: { items: job.id ? [job] : [], next: "" } });
    if (path.endsWith("/control")) {
      expect(req.postDataJSON()).toEqual({ action: "pause", revision: 1 });
      job = { ...job, status: "paused", revision: 2 };
      return route.fulfill({ status: 204 });
    }
    if (job.id && path.endsWith("/" + job.id))
      return route.fulfill({
        json: {
          rollout: job,
          targets: [
            { device: "gateway-b", batch: 1, status: "ready" },
            { device: "gateway-a", batch: 2, status: "queued" },
          ],
        },
      });
    throw Error("Unexpected " + path);
  });
  page.on("dialog", (dialog) => dialog.accept());
  await page.goto("./#/field/fleet");
  await page.getByRole("button", { name: "OTA 固件升级" }).click();
  await page
    .getByLabel("签名固件清单")
    .setInputFiles({
      name: "manifest.json",
      mimeType: "application/json",
      buffer: Buffer.from(JSON.stringify(manifest)),
    });
  await page.getByLabel("同时上传固件文件").check();
  await page
    .getByLabel("固件文件", { exact: true })
    .setInputFiles({
      name: "t1.bin",
      mimeType: "application/octet-stream",
      buffer: bytes,
    });
  const upload = page.getByRole("button", { name: "上传并登记" });
  const started = page.waitForRequest("https://artifacts.test/iot-firmware/field/field-gateway/T1/2/t1.bin?put=yes");
  await upload.click();
  await started;
  try {
    await expect(upload).toBeDisabled();
    const jobsLoaded = page.waitForResponse((r) => new URL(r.url()).pathname.endsWith("/ota/jobs"));
    await page.getByRole("button", { name: "刷新状态" }).click();
    await jobsLoaded;
    await expect(upload).toBeDisabled();
  } finally {
    resumeUpload();
  }
  await expect(page.getByText("固件清单已验签并登记")).toBeVisible();
  await expect(page.getByRole("option", { name: /现场网关/ })).toHaveCount(1);
  await page.getByLabel("目标固件").selectOption("storage");
  await expect(page.getByRole("checkbox", { name: /battery/ })).toBeVisible();
  await expect(page.getByRole("checkbox", { name: /gateway-a/ })).toHaveCount(0);
  await page.getByLabel("目标固件").selectOption("gateway");
  await expect(
    page.getByRole("checkbox", { name: /battery|other-hardware/ }),
  ).toHaveCount(0);
  await page.getByRole("button", { name: "加载更多设备" }).click();
  await page.getByRole("checkbox", { name: /gateway-b/ }).check();
  await page.getByRole("checkbox", { name: /gateway-a/ }).check();
  for (const action of ["刷新状态", "刷新"]) {
    const jobsLoaded = page.waitForResponse((response) => new URL(response.url()).pathname.endsWith("/ota/jobs"));
    await page.getByRole("button", { name: action, exact: true }).click();
    await jobsLoaded;
  }
  await expect(page.getByRole("checkbox", { name: /gateway-b.*第 1 批/ })).toBeChecked();
  await page.getByLabel("设备 ID 前缀").fill("gateway-a");
  await page.getByRole("button", { name: "筛选兼容设备" }).click();
  await expect(page.getByRole("checkbox", { name: /gateway-b/ })).toHaveCount(0);
  await expect(page.getByRole("checkbox", { name: /gateway-a.*第 2 批/ })).toBeChecked();
  const refreshed = page.waitForResponse(response => new URL(response.url()).pathname.endsWith("/ota/inventory"));
  await page.getByRole("button", { name: "发布到 2 台设备" }).click();
  await refreshed;
  await expect(page.getByRole("checkbox", { name: /gateway-a|gateway-b/ })).toHaveCount(0);
  await expect(page.getByRole("button", { name: "加载更多设备" })).toHaveCount(0);
  await expect(
    page.getByRole("row", { name: /gateway-a.*2.*等待批次/ }),
  ).toBeVisible();
  if (failRefresh) {
    await expect(page.getByText(/提交成功，刷新失败/)).toBeVisible();
    await page.getByRole("button", {name:"刷新状态"}).click();
    await expect.poll(() => inventoryReads).toBe(2);
  }
  await page.getByRole("button", { name: "暂停发布" }).click();
  await expect(page.getByRole("button", { name: "继续发布" })).toBeVisible();
}

test("operators can enable OTA when publishing a custom product model", async ({ page }) => {
  const model = {
    id: "field-gateway", label: "现场网关", version: 1, supportsOta: true,
    metrics: [{ key: "temp", label: "温度", unit: "", min: 0, max: 100 }], commands: [],
  };
  let published = false;
  await page.route("**/console/api/**", async (route) => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session"))
      return route.fulfill({ json: { user: "operator", fleet: true, tenants: { field: { write: true, registerDevices: true } } } });
    if (path.endsWith("/devices"))
      return route.fulfill({ json: { items: [], next: "" } });
    if (path.endsWith("/models") && route.request().method() === "POST") {
      expect(route.request().postDataJSON()).toEqual(model);
      published = true;
      return route.fulfill({ status: 204 });
    }
    if (path.endsWith("/models"))
      return route.fulfill({ json: { items: published ? [{ ...model, metricLabels: { temp: "温度" } }] : [], hasMore: false } });
    if (path.endsWith("/models/field-gateway/versions/1"))
      return route.fulfill({ json: model });
    throw Error("Unexpected " + path);
  });
  await page.goto("./#/field/fleet");
  await page.getByRole("button", { name: "产品物模型" }).click();
  const capability = page.getByRole("checkbox", { name: "支持 OTA 固件升级" });
  await expect(capability).not.toBeChecked();
  await page.getByLabel("产品 ID", { exact: true }).fill(model.id);
  await page.getByLabel("产品名称").fill(model.label);
  await page.getByLabel("键名").fill("temp");
  await page.getByLabel("名称", { exact: true }).fill("温度");
  await capability.check();
  await page.getByRole("button", { name: "发布下一版本" }).click();
  await expect(page.getByRole("row", { name: /现场网关.*支持 OTA/ })).toBeVisible();
  await capability.uncheck();
  await page.getByRole("button", { name: "查看定义" }).click();
  await page.getByRole("button", { name: "载入定义" }).click();
  await expect(capability).toBeChecked();
});

test("device firmware links to its tenant's latest rollout independently of publish permissions", async ({ page }) => {
  const job = "191c02b7-dcb5-4106-9d80-371e00d12a96";
  const device = {deviceId: "ota", productId: "sensor", modelVersion: 3, lifecycle: "active"};
  const model = {id: "sensor", version: 3, label: "网关", metrics: [], supportsOta: true};
  let lastJob = job;
  await page.route("**/console/api/**", route => {
    const path = new URL(route.request().url()).pathname.replace("/console/api", "");
    const json = (value: unknown) => route.fulfill({ json: value });
    if (path === "/session") return json({user: "viewer", tenants: {field: {}}, fleet: true});
    if (!path.startsWith("/tenants/field/")) throw Error("Unexpected tenant " + path);
    if (path.endsWith("/ota/jobs/" + job)) return json({
      rollout: {id: job, product: "sensor", version: "2.1", status: "paused", batch: 2},
      targets: [{device: "ota", batch: 1, status: "failed", detail: "自检失败"}],
    });
    if (path.endsWith("/ota/firmware")) return json({
      version: "2.0", hardware: "T1", lastJob, status: "failed", targetVersion: "2.1",
    });
    if (path.endsWith("/versions/3")) return json(model);
    if (path.endsWith("/models") || path.endsWith("/telemetry")) return json({items: []});
    if (path.endsWith("/devices")) return json({items: [device]});
    if (path.endsWith("/devices/ota")) return json(device);
    if (path.endsWith("/access")) return json({productId: "sensor", protocol: "modbus-tcp"});
    if (path.endsWith("/status")) return json({online: true});
    throw Error("Unexpected request " + path);
  });
  for (const section of ["devices", "fleet"]) {
    await page.goto("./#/field/" + section + "/ota");
    await page.getByText("固件状态", {exact:true}).click();
    await expect(page.getByText("T1 · 当前运行版本 2.0")).toBeVisible();
    await expect(page.getByText(/最近任务 · 目标版本 2.1 · 失败/)).toBeVisible();
    await page.getByRole("link", {name: "查看发布任务"}).click();
    await expect(page).toHaveURL(new RegExp("/field/fleet/ota/jobs/" + job + "$"));
    await expect(page.getByRole("row", {name: /ota.*失败.*自检失败/})).toBeVisible();
    await expect(page.getByRole("button", {name:"继续发布"})).toHaveCount(0);
    await page.reload();
    await expect(page.getByText("自检失败")).toBeVisible();
    await page.goBack();
    await expect(page.getByText("固件状态", {exact:true})).toBeVisible();
  }
  lastJob = "";
  await page.getByText("固件状态", {exact:true}).click();
  await expect(page.getByText("T1 · 当前运行版本 2.0")).toBeVisible();
  await expect(page.getByRole("link", {name: "查看发布任务"})).toHaveCount(0);
  model.supportsOta = false;
  await page.goto("./#/field/devices/ota");
  await expect(page.getByRole("heading", {name: "ota",exact:true})).toBeVisible();
  await expect(page.getByText("固件状态", {exact:true})).toHaveCount(0);
});

test("OTA retry reuses the job ID and leaving the tab stops follow-up requests", async ({
  page,
}) => {
  const ids: string[] = [];
  const firmware = { product: "meter", hardware: "T1", fromVersion: "1", version: "2" };
  let release!: () => void;
  const hold = new Promise<void>((resolve) => {
    release = resolve;
  });
  let detailReads = 0;
  await page.route("**/console/api/**", async (route) => {
    const req = route.request();
    const path = new URL(req.url()).pathname;
    const json = (body: unknown) => route.fulfill({ json: body });
    if (path.endsWith("/session"))
      return json({
        user: "operator",
        fleet: true,
        tenants: { t: { write: true, registerDevices: true } },
      });
    if (path.endsWith("/models") || path.endsWith("/devices")) return json({ items: [], next: "" });
    if (path.endsWith("/firmware")) {
      if (req.method() === "POST") return route.fulfill({ status: 204 });
      return new URL(req.url()).searchParams.has("after")
        ? json({ items: [{ id: "f1", firmware }], next: "" })
        : json({ items: [{ id: "new", firmware: { ...firmware, version: "3" } }], next: "new" });
    }
    if (path.endsWith("/inventory"))
      return json({
        items: [{ device: "meter-A", product: "meter", hardware: "T1", version: "1" }],
        next: "",
      });
    if (path.endsWith("/jobs")) {
      if (req.method() === "GET") return json({ items: [], next: "" });
      ids.push(req.postDataJSON().id);
      if (ids.length === 1) return route.fulfill({ status: 503, body: "暂不可用" });
      await hold;
      return route.fulfill({ status: 204 });
    }
    if (path.includes("/jobs/")) {
      detailReads++;
      return route.fulfill({ status: 404 });
    }
    throw Error("Unexpected route " + path);
  });
  page.on("dialog", (dialog) => dialog.accept());
  await page.goto("./#/t/fleet");
  await page.getByRole("button", { name: "OTA 固件升级" }).click();
  const selection = page.getByLabel("目标固件");
  await page.getByRole("button", {name:"加载更多固件"}).click();
  await selection.selectOption("f1");
  await page.getByRole("checkbox", { name: /meter-A/ }).check();
  await page.getByLabel(/签名固件清单/).setInputFiles({
    name: "new.json", mimeType: "application/json", buffer: Buffer.from(JSON.stringify(firmware)),
  });
  await page.getByRole("button", {name:"验签并登记"}).click();
  await expect(page.getByText("固件清单已验签并登记")).toBeVisible();
  await expect(selection).toBeEnabled();
  await expect(selection).toHaveValue("f1");
  await expect(page.getByRole("checkbox", { name: /meter-A/ })).toBeChecked();
  const publish = page.getByRole("button", { name: "发布到 1 台设备" });
  await publish.click();
  await expect(page.getByText("暂不可用")).toBeVisible();
  try {
    await publish.click();
    await expect.poll(() => ids.length).toBe(2);
    expect(ids[0]).toBeTruthy();
    expect(ids[1]).toBe(ids[0]);
    await expect(selection).toBeDisabled();
    await expect(page.getByRole("button", { name: "刷新", exact: true })).toBeDisabled();
    await page.getByRole("button", { name: "设备与影子" }).click();
    await expect(selection).toHaveCount(0);
    const done = page.waitForResponse((r) => r.url().endsWith("/jobs") && r.status() === 204);
    // Returning while the old POST is pending mounts another journal for the same resource.
    await page.getByRole("button", { name: "OTA 固件升级" }).click();
    const pending = page.getByText(/待核对的提交/);
    await expect(pending).toBeVisible();
    release();
    await done;
    await expect(pending).toHaveCount(0);
    await page.getByRole("button", { name: "设备与影子" }).click();
    await page.getByRole("button", { name: "刷新", exact: true }).click();
    await expect(page.getByRole("button", { name: "筛选", exact: true })).toBeEnabled();
    expect(detailReads).toBe(0);
  } finally {
    release();
  }
});

test("refreshing OTA status clears a recovered inventory error without masking a job error", async ({ page }) => {
  let inventoryOffline = true;
  let jobsOffline = false;
  await page.route("**/console/api/**", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session")) {
      return route.fulfill({ json: {
        user: "operator", fleet: true, tenants: { field: { write: true, registerDevices: true } },
      } });
    }
    if (path.endsWith("/firmware")) {
      const firmware = { product: "sensor", hardware: "T1", fromVersion: "1", version: "2" };
      return route.fulfill({ json: { items: [{ id: "fw", firmware }], next: "" } });
    }
    if (path.endsWith("/inventory")) {
      if (inventoryOffline) return route.fulfill({ status: 503, body: "inventory offline" });
      return route.fulfill({ json: { items: [{ device: "eligible", version: "1" }], next: "" } });
    }
    if (jobsOffline && path.endsWith("/jobs")) return route.fulfill({ status: 503, body: "jobs offline" });
    return route.fulfill({ json: { items: [], next: "" } });
  });
  await page.goto("./#/field/fleet");
  await page.getByRole("button", { name: "OTA 固件升级" }).click();
  await page.getByLabel("目标固件").selectOption("fw");
  const error = page.getByText(/inventory offline/);
  const refresh = page.getByRole("button", { name: "刷新状态" });
  await expect(error).toBeVisible();
  inventoryOffline = false;
  await refresh.click();
  await expect(page.getByRole("checkbox", { name: /eligible/ })).toBeVisible();
  await expect(error).toHaveCount(0);

  jobsOffline = inventoryOffline = true;
  await refresh.click();
  await expect(error).toBeVisible();
  await expect(page.getByText(/jobs offline/)).toBeVisible();
  inventoryOffline = false;
  await page.getByRole("button", { name: "筛选兼容设备" }).click();
  await expect(page.getByRole("checkbox", { name: /eligible/ })).toBeVisible();
  await expect(error).toHaveCount(0);
  await expect(page.getByText(/jobs offline/)).toBeVisible();
});
