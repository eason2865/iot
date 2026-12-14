export type Grant = {
  write: boolean;
  diagnose: boolean;
  registerDevices?: boolean;
};
export type Overview = {
  deviceCount: number;
  commandCount: number;
  unsuccessfulCommands: number;
  hourlyTelemetry: number[];
  windowStart: string;
};
export type ServiceTarget = { name: string; up: number; total: number };
export type Monitoring = { at: string; services: ServiceTarget[] };

export const serviceNames: Record<string, string> = {
  "management-api": "管理网关",
  "iot-core": "核心服务",
  "telemetry-ingestor": "遥测接入",
  "device-worker": "设备处理",
};
export function targetState(s: ServiceTarget) {
  if (!s.total) return "暂无样本";
  if (!s.up) return "抓取失败";
  return s.up === s.total ? "抓取正常" : "部分抓取失败";
}
export const commandStates: Record<string, string> = {
  created: "已创建",
  published: "已发布",
  sent: "已下发",
  acked: "已回执",
  failed: "失败（下发或执行）",
  timeout: "超时",
  expired: "下发已过期",
};

export type CommandTrace = {
  state: string;
  stages?: {
    name: string;
    start: string;
    durationMs: number;
    status: string;
  }[];
};

export type Device = { deviceId: string; productId: string; createdAt: string };
export type CommandRecord = {
  id: string;
  tenantId: string;
  deviceId: string;
  status: string;
  createdAt: string;
  expiresAt: string;
  timeoutReason?: "delivery_unknown" | "ack_deadline_elapsed";
  payload: unknown;
  result?: { status: "acked" | "failed"; errorCode?: string; payload: unknown };
  updatedAt: string;
};
export function commandLabel({
  status, result, timeoutReason,
}: Pick<CommandRecord, "status" | "result" | "timeoutReason">) {
  if (status === "failed") return result?.status === "failed" ? "设备执行失败" : "下发失败";
  if (status !== "timeout") return commandStates[status] ?? status;

  const label = timeoutReason === "delivery_unknown" ? "投递结果未知" : "回执超时";
  if (!result) return label;
  const outcome = result.status === "acked" ? "执行成功" : "执行失败";
  return `${label} · 迟到回执（${outcome}）`;
}
export type Page<T> = { items: T[]; nextCursor?: string };
export function stamp(value?: string | number) {
  return value && !String(value).startsWith("0001-")
    ? new Date(value).toLocaleString("zh-CN", { hour12: false })
    : "—";
}
export function messageOf(e: unknown) {
  return e instanceof Error ? e.message : "请求失败";
}
