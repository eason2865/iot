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
  failed: "执行失败",
  timeout: "已超时",
};

export type CommandTrace = {
  state: string;
  stages?: { name: string; start: string; durationMs: number; status: string }[];
};
