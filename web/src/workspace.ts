import { locale, tr } from "./i18n.ts";
export type Grant = {
  permissions?: import("./permissions.ts").Permission[];
  roles?: string[];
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
  "management-api": tr('管理网关'),
  "iot-core": tr('核心服务'),
  "telemetry-ingestor": tr('遥测接入'),
  "device-worker": tr('设备处理'),
};
export function targetState(s: ServiceTarget) {
  if (!s.total) return tr('暂无样本');
  if (!s.up) return tr('抓取失败');
  return s.up === s.total ? tr('抓取正常') : tr('部分抓取失败');
}
export const commandStates: Record<string, string> = {
  created: tr('已创建'),
  published: tr('已发布'),
  sent: tr('已下发'),
  acked: tr('已回执'),
  failed: tr('失败（下发或执行）'),
  timeout: tr('超时'),
  expired: tr('下发已过期'),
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
  if (status === "failed") return result?.status === "failed" ? tr('设备执行失败') : tr('下发失败');
  if (status !== "timeout") return commandStates[status] ?? status;

  const label = timeoutReason === "delivery_unknown" ? tr('投递结果未知') : tr('回执超时');
  if (!result) return label;
  const outcome = result.status === "acked" ? tr('执行成功') : tr('执行失败');
  return `${label} · ${tr("迟到回执")}（${outcome}）`;
}
export type Page<T> = { items: T[]; nextCursor?: string };
export function stamp(value?: string | number) {
  if (value === undefined || value === null || value === "" || String(value).startsWith("0001-")) return "—";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? "—" : date.toLocaleString(locale, { hour12: false });
}
export function messageOf(e: unknown) {
  return e instanceof Error ? e.message : tr('请求失败');
}
