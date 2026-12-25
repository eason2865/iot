import { tr } from "../../i18n.ts";
export const maxDevices = 500;
export const maxBatchMinutes = 10080;
export const otaStates: Record<string, string> = {
  running: tr('发布中'),
  paused: tr('已暂停'),
  cancelled: tr('已取消'),
  completed: tr('全部成功'),
  completed_with_failures: tr('结束（含失败）'),
  queued: tr('等待批次'),
  ready: tr('等待领取'),
  downloading: tr('下载中'),
  installing: tr('安装 / 重启中'),
  succeeded: tr('成功'),
  failed: tr('失败'),
  expired: tr('超时'),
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
