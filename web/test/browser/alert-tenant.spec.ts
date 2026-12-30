import { test, expect } from "@playwright/test";

const report = {
  evidence: {start:"2025-12-31T23:55:00Z", end:"2026-01-01T00:00:00Z",measure:"异常数",metric:"2",traces:"3 条"},
  modelStatus: "ok", advice:"检查上游",
};

test("a tenant change discards visible and in-flight alert previews", async ({ page }) => {
  const alert = { id: "unit", service: "device-worker", title: "设备消息异常", status: "firing", at: "2026-01-01T00:00:00Z", rule: "iot-dlq-writes", report, delivery: "exhausted", pendingChannels: ["webhook"] };
  const confirmations: string[] = [];
  let calls = 0;
  const delayed = Promise.withResolvers<void>();
  await page.route("**/console/api/**", async route => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/session"))
      return route.fulfill({ json: { user: "operator", platformAlerts: true, tenants: { a: { write: true }, b: { write: true } } } });
    if (path.endsWith("/alerts")) return route.fulfill({ json: { items: [alert] } });
    if (path.endsWith("/messages")) {
      const tenant = path.includes("/tenants/a/") ? "a" : "b";
      if (++calls === 2) await delayed.promise;
      return route.fulfill({ json: { answer: "请确认", preview: {
        kind: "replay", device: "meter-" + tenant, tenant, token: "preview-" + tenant,
        operationId: "op", expires: Math.floor(Date.now()/1000) + 300,
      } } });
    }
    if (path.endsWith("/confirmations")) {
      confirmations.push(path + " " + route.request().postDataJSON().token);
      return route.fulfill({ json: { message: "已受理" } });
    }
    throw new Error("Unexpected request " + path);
  });
  const open = () => page.getByRole("button", { name: alert.title }).click();
  const ask = async () => {
    const question = page.getByRole("textbox", { name: "就这条告警追问" });
    await question.fill("检查事件");
    await question.press("Enter");
  };
  const confirm = page.getByRole("button", { name: "确认执行" });
  // History navigation can change the tenant even while the modal is open.
  await page.goto("./#/b/alerts");
  await page.getByRole("button", { name: alert.title }).waitFor();
  await page.goto("./#/a/alerts");
  await expect(page.getByRole("cell", { name: "重试已耗尽" })).toBeVisible();
  await open();
  await expect(page.getByRole("dialog")).toContainText("异常数：2；Tempo：3 条");
  await page.getByText("模型建议（待核实）",{exact:true}).click();
  await expect(page.getByText("检查上游",{exact:true})).toBeVisible();
  await expect(page.getByRole("dialog")).toContainText("未确认渠道 · webhook（重试已耗尽）");
  await ask();
  await expect(confirm).toBeVisible();
  const started = page.waitForRequest("**/tenants/a/alerts/unit/messages");
  await ask();
  await started;
  await page.goBack();
  await expect(page.getByRole("combobox", { name: "当前租户" })).toHaveValue("b");
  await open();
  const finished = page.waitForEvent("requestfinished", r => r.url().endsWith("/tenants/a/alerts/unit/messages"));
  delayed.resolve();
  await finished;
  await expect(confirm).toHaveCount(0);
  await ask();
  await expect(page.getByText("b / meter-b")).toBeVisible();
  await confirm.click();
  await expect(page.getByText("已受理", { exact: true })).toBeVisible();
  expect(confirmations).toEqual(["/console/api/tenants/b/alerts/unit/confirmations preview-b"]);
});

test("manual status refresh supersedes a slow command poll", async ({page}) => {
  const delayed = Promise.withResolvers<void>();
  let reads = 0;
  await page.route("**/console/api/**", async route => {
    const path = new URL(route.request().url()).pathname;
    const json = (json: unknown) => route.fulfill({json});
    if (path.endsWith("/session")) return json({user:"operator",platformAlerts:true,tenants:{a:{write:true}}});
    if (path.endsWith("/alerts")) return json({items:[{id:"unit",service:"device-worker",title:"设备消息异常",status:"firing",at:"2026-01-01T00:00:00Z",rule:"iot-dlq-writes", report}]});
    if (path.endsWith("/messages")) return json({answer:"请确认",preview:{kind:"command",device:"meter",tenant:"a",token:"token",operationId:"op",expires:Math.floor(Date.now()/1000)+300}});
    if (path.endsWith("/confirmations")) return json({id:"cmd"});
    if (path.endsWith("/commands/cmd")) {
      const first = ++reads === 1;
      if (first) await delayed.promise;
      return json({id:"cmd",status:reads < 3?"sent":"acked"});
    }
    throw Error("Unexpected request "+path);
  });
  await page.goto("./#/a/alerts");
  await page.getByRole("button",{name:"设备消息异常"}).click();
  const input = page.getByRole("textbox",{name:"就这条告警追问"});
  await input.fill("查询设备");
  await input.press("Enter");
  await page.getByRole("button",{name:"确认执行"}).click();
  await expect.poll(()=>reads).toBe(1);
  const aborted = page.waitForEvent("requestfailed", r=>r.url().endsWith("/commands/cmd"));
  await page.getByRole("button",{name:"刷新执行状态"}).click();
  await aborted;
  delayed.resolve();
  await expect.poll(() => reads, { timeout: 8000 }).toBe(3);
  await expect(page.getByRole("dialog")).toContainText("已回执");
});

test("platform-only viewers can read alert reports without tenant operations", async ({ page }) => {
  await page.route("**/console/api/session", route => route.fulfill({
    json: { user: "operations", platformAlerts: true, tenants: {} },
  }));
  await page.route("**/console/api/alerts", route => route.fulfill({
    json: { items: [{ id: "unit", service: "device-worker", title: "设备消息异常",
      status: "firing", at: new Date().toISOString(), rule: "iot-dlq-writes", report }] },
  }));
  await page.goto("./#/alerts");
  await page.getByRole("button", { name: "设备消息异常" }).click();
  await expect(page.getByText("告警摘要")).toBeVisible();
  await expect(page.getByRole("button", { name: "查看相关日志" })).toHaveCount(0);
  await expect(page.getByRole("textbox", { name: "就这条告警追问" })).toHaveCount(0);
});
