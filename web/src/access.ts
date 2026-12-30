import { tr } from "./i18n.ts";
import { label } from "./permissions.ts";
import type { Grant } from "./workspace";
export type Access = {
  disabled?: boolean;
  manageUsers?: boolean;
  audit?: boolean;
  platformAlerts?: boolean;
  tenants: Record<string, Grant>;
};
export type Person = Access & {
  username: string;
  revision: number;
  email: string;
  displayName?: string;
  oidcOnly?: boolean;
};
export type AccessChanges = {
  before: Access | null;
  after: Access;
  keyChanged: boolean;
  emailChanged?: boolean;
};
export function hasAccess(a: Access) {
  return a.manageUsers || a.audit || a.platformAlerts || Object.keys(a.tenants).length > 0;
}
export const actions: Record<string, string> = {
  "role.create": tr("新增角色"),
  "role.update": tr("编辑角色"),
  "role.delete": tr("删除角色"),
  "account.oidc.create": tr('统一登录开通人员'),
  "account.oidc.link": tr('关联统一登录身份'),
  "account.bootstrap": tr('初始化人员'),
  "alert.dlq.replay": tr('确认单条死信重放'),
  "alert.shadow.confirm": tr('确认助手采样周期修改'),
  "alert.question": tr('告警追问'),
  "device.register": tr('注册设备'),
  "fleet.model.publish": tr('发布产品物模型'),
  "fleet.import": tr('批量导入设备'),
  "device.access.update": tr('更新设备接入配置'),
  "fleet.device.update": tr('更新设备台账'),
  "fleet.shadow.update": tr('更新期望配置'),
  "fleet.rule.update": tr('替换业务告警规则'),
  "fleet.rule.create": tr('创建业务告警规则'),
  "fleet.webhook.retry": tr('补发告警通知'),
  "fleet.alarm.confirm": tr('确认设备告警'),
  "fleet.alarm.analysis": tr('分析设备告警'),
  "ota.firmware.upload": tr('申请固件上传地址'),
  "ota.firmware.publish": tr('登记签名固件'),
  "ota.rollout.create": tr('创建固件发布任务'),
  "ota.rollout.control": tr('变更固件发布状态'),
  "insight.profile.save": tr('保存测点预测配置'),
  "insight.run.create": tr('生成测点预测'),
  "insight.scenario.suggest": tr('询问测点助手'),
  "insight.vehicle.question": tr('询问车辆助手'),
  "command.create": tr('下发命令'),
  "command.diagnose": tr('诊断命令'),
  "account.create": tr('开通人员'),
  "account.update": tr('变更账号与授权'),
};
export function roles(a: Access) {
  return (
    [
      a.manageUsers && tr('人员管理员'),
      a.audit && tr('审计员'),
      a.platformAlerts && tr('平台值班员'),
    ]
      .filter(Boolean)
      .join("、") || tr('租户成员')
  );
}
export const businessWriteLabel = tr('业务写入（含命令下发、规则修改与通知补发）');
export const deviceManagementLabel = tr('设备管理与凭据维护');

export function permissions(g: Grant) {
  if (g.roles || g.permissions)
    return [...(g.roles ?? []), ...(g.permissions ?? []).map(label)].join(" · ");
  return [
    tr('查看'),
    g.registerDevices && deviceManagementLabel,
    g.write && businessWriteLabel,
    g.diagnose && tr('诊断分析'),
  ]
    .filter(Boolean)
    .join("、");
}
