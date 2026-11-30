import type { Grant } from "./workspace";
export type Request = <T>(
  path: string,
  method?: string,
  body?: unknown,
) => Promise<T>;
export type Access = {
  disabled?: boolean;
  manageUsers?: boolean;
  audit?: boolean;
  platformAlerts?: boolean;
  tenants: Record<string, Grant>;
};
export type Person = Access & { username: string; revision: number };
export const actions: Record<string, string> = {
  "account.bootstrap": "初始化人员",
  "alert.question": "告警追问",
  "device.register": "注册设备",
  "command.create": "下发命令",
  "command.diagnose": "诊断命令",
  "account.create": "开通人员",
  "account.update": "变更账号与授权",
};
export function roles(a: Access) {
  return (
    [
      a.manageUsers && "人员管理员",
      a.audit && "审计员",
      a.platformAlerts && "平台值班员",
    ]
      .filter(Boolean)
      .join("、") || "租户成员"
  );
}
export function permissions(g: Grant) {
  return [
    "查看",
    g.registerDevices && "设备注册",
    g.write && "命令下发",
    g.diagnose && "命令诊断",
  ]
    .filter(Boolean)
    .join("、");
}
