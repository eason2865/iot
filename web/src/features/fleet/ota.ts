export const otaStates: Record<string, string> = {
  running: "发布中",
  paused: "已暂停",
  cancelled: "已取消",
  completed: "全部成功",
  completed_with_failures: "结束（含失败）",
  queued: "等待批次",
  ready: "等待领取",
  downloading: "下载中",
  installing: "安装 / 重启中",
  succeeded: "成功",
  failed: "失败",
  expired: "超时",
};

export type Firmware = {
  product: string;
  hardware: string;
  fromVersion: string;
  version: string;
  url: string;
  sha256: string;
  size: string;
  signature: string;
};
export type FirmwareEntry = { id: string; firmware: Firmware };
export type InventoryDevice = {
  device: string;
  product: string;
  hardware: string;
  version: string;
};
