# 设备运维控制台

控制台位于 management-api 的 `/console/`。前端在 `web/` 独立开发，Vite 构建的静态文件随 Go 网关发布。页面显示按租户隔离的设备、最近上报、遥测、命令和执行结果。用户可以下发命令，或在命令详情中按需调用 ops-agent。

## 工作台与权限

| 页面 | 数据与操作 | 授权范围 |
| --- | --- | --- |
| 工作台总览 | 注册设备总数、过去 24 小时创建的命令及失败或超时数、按接收时间统计的每小时遥测、最近五条命令 | 当前租户 |
| 设备管理 | 设备 ID 定位、注册、在线状态、最近上报、遥测和下发命令 | 注册需该租户的 `registerDevices`，下发需 `write` |
| 命令中心 | 按设备与状态筛选、查询回执、追踪和诊断 | 当前租户，诊断需 `diagnose` |
| 平台监控 | 四项服务的成功抓取目标数与已发现目标数，Grafana 深入分析入口 | `platformAlerts`；Grafana 独立鉴权 |
| 告警会话 | 搜索告警、筛选触发或恢复事件、打开报告并追问 | `platformAlerts` |
| 租户与权限 | 查看本人获授权的租户和操作权限，切换工作台 | 当前账号 |

首页遥测支持 6、12、24 小时视图。租户汇总采用同一个数据库快照。服务监控读取 Prometheus 的即时查询，未发现目标显示「暂无样本」。已有数据库升级时运行项目迁移，以安装租户遥测接收时间索引。

## 配置人员访问

此版本使用独立的人员账号和随机访问密钥。每人生成一个密钥，通过团队的凭据管理工具交给本人。在服务端只保存个人密钥的 SHA-256 十六进制摘要。所有网关副本使用同一份配置。以下命令生成一组材料，输出的个人密钥和签名密钥均需保密。

```sh
person_key=$(openssl rand -hex 32)
printf '%s' "$person_key" | openssl dgst -sha256
openssl rand -hex 32  # sessionKey
```

将配置保存为权限 0600 的本地 JSON 文件，放在 Git 工作区外。替换以下占位值：

```json
{
  "sessionKey": "<随机会话签名密钥>",
  "users": {
    "operator": {
      "keyHash": "<个人密钥摘要>",
      "tenants": {"factory": {"write": true, "diagnose": true, "registerDevices": true}}
    }
  },
  "tenants": {
    "factory": {
      "management": "<已登记到 factory 的管理 API 租户令牌>",
      "operator": "<ops-agent 为 factory 配置的 operatorToken>"
    }
  },
  "grafanaURL": "https://grafana.example.org"
}
```

- 在 management-api 的 `MANAGEMENT_API_TOKENS` 中登记 `{"<租户令牌>":"factory"}`。维护已有映射时合并新条目。控制台会在启动时检查令牌所属租户。
- 用户被授予某租户即有查看权限。`write` 控制下发命令，`diagnose` 控制调用诊断。只读账号可将两项设为 false。仅启用设备查询时可省略 `operator`。`grafanaURL` 可省略；配置后侧栏提供链接，Grafana 自行鉴权。
- 启用诊断时配置已有的 ops-agent 和 management-api 单命令读取凭据。网关默认访问 `http://ops-agent:8084`，也可通过 `CONSOLE_AGENT_URL` 指定。模型、Prometheus 或 Tempo 的可用性在诊断页分别显示。
- 会话有效期八小时，通过 HttpOnly、SameSite=Strict Cookie 传递。对外发布时使用 HTTPS；本机环回地址可用 HTTP。修改 Secret 后滚动更新全部网关副本。移除账号、轮换个人密钥摘要或会话签名密钥，会使对应旧会话失效。下发操作在网关日志中记录人员、租户、设备、命令 ID 和 HTTP 状态。

## 构建和部署

使用 Node.js 24、pnpm 11.25.0 和项目规定的 Go 工具链。`make build` 会先安装锁定的前端依赖，进行 TypeScript 检查并构建，再将页面嵌入网关二进制。直接使用 `go run ./cmd/management-api` 时，先运行 `make web-build`。

```sh
make build
docker build -t iot-app:3.5 .
kubectl -n iot create secret generic iot-console --from-file=CONSOLE_CONFIG=/path/to/console.json
```

将镜像导入本地节点或推送到集群可访问的仓库，在当前部署 values 中增加 `console.existingSecret: iot-console`，保留原环境参数执行 Helm 升级。该 Secret 只挂到 management-api。单机运行可直接设置进程的 `CONSOLE_CONFIG` 环境变量。

本地网关转发到 18080 后，在浏览器打开 `http://localhost:18080/console/`。使用配置中的人员账号和个人访问密钥登录。前端开发可在 `web/` 执行 `pnpm install --frozen-lockfile` 和 `pnpm dev`，打开 Vite 输出的地址加 `/console/`；开发服务器将控制台 API 请求转发至本机 18080。

## 平台告警会话

获授权的人员登录后可从左侧「告警会话」查看最近 50 条平台告警事件。点击告警标题打开会话，查看事件时间、服务、取证报告并继续追问。多轮追问使用当前弹窗中最近四轮上下文，关闭后清空。模型不可用时仍可查看已有报告。

告警来自 Grafana 的服务级规则，覆盖整个平台。仅给平台值班人员在 `CONSOLE_CONFIG.users.<账号>` 设置 `"platformAlerts": true`。租户的 `diagnose` 权限仅用于命令诊断。

沿用 Grafana Webhook 和独立告警队列，启用 `opsAgent.alerts.enabled`。生成独立的至少 32 字节随机凭据，在 Agent Secret 的 `OPS_ALERT_CONSOLE_TOKEN` 和 `CONSOLE_CONFIG` 的顶层 `alertToken` 配置同一值。轮换后滚动更新两个服务。仅使用控制台接收报告时可以省略钉钉 URL 和签名密钥。追问使用 Agent 已配置的模型。
