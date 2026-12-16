import type { Grant } from "./workspace";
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
  "alert.dlq.replay": "确认单条死信重放",
  "alert.shadow.confirm": "确认助手采样周期修改",
  "alert.question": "告警追问",
  "device.register": "注册设备",
  "fleet.model.publish": "发布产品物模型",
  "fleet.import": "批量导入设备",
  "device.access.update": "更新设备接入配置",
  "fleet.device.update": "更新设备台账",
  "fleet.shadow.update": "更新期望配置",
  "fleet.rule.create": "创建业务告警规则",
  "fleet.webhook.retry": "补发告警通知",
  "fleet.alarm.confirm": "确认设备告警",
  "fleet.alarm.analysis": "分析设备告警",
  "ota.firmware.upload": "申请固件上传地址",
  "ota.firmware.publish": "登记签名固件",
  "ota.rollout.create": "创建固件发布任务",
  "ota.rollout.control": "变更固件发布状态",
  "insight.profile.save": "保存测点预测配置",
  "insight.run.create": "生成测点预测",
  "insight.scenario.suggest": "询问测点助手",
  "insight.vehicle.question": "询问车辆助手",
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
export const businessWriteLabel = "业务写入（含命令下发、规则修改与通知补发）";
export const deviceManagementLabel = "设备管理与凭据维护";

export function permissions(g: Grant) {
  return [
    "查看",
    g.registerDevices && deviceManagementLabel,
    g.write && businessWriteLabel,
    g.diagnose && "命令诊断",
  ]
    .filter(Boolean)
    .join("、");
}
