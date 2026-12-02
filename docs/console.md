# 设备运维控制台

控制台位于 management-api 的 `/console/`。前端在 `web/` 独立开发，Vite 构建的静态文件随 Go 网关发布。页面显示按租户隔离的设备、最近上报、遥测、命令和执行结果。用户可以下发命令，或在命令详情中按需调用 ops-agent。

## 工作台与权限

| 页面 | 数据与操作 | 授权范围 |
| --- | --- | --- |
| 工作台总览 | 注册设备总数、过去 24 小时创建的命令及失败或超时数、按接收时间统计的每小时遥测、最近五条命令 | 当前租户 |
| 设备工作台 | 产品物模型、批量导入、设备影子、测点曲线、业务告警和能源站点 | 发布模型、导入与设备变更需 `registerDevices`，期望配置与规则需 `write`，AI 分析需 `diagnose` |
| 设备管理 | 设备 ID 定位、注册、在线状态、最近上报、遥测和下发命令 | 注册需该租户的 `registerDevices`，下发需 `write` |
| 命令中心 | 按设备与状态筛选、查询回执、追踪和诊断 | 当前租户，诊断需 `diagnose` |
| 平台监控 | 四项服务的成功抓取目标数与已发现目标数，Grafana 深入分析入口 | `platformAlerts`；Grafana 独立鉴权 |
| AI 告警助手 | 搜索告警、筛选触发或恢复事件、打开报告并追问 | `platformAlerts` |
| 操作审计 | 按时间倒序查询操作人、租户、对象、结果和授权变化 | 跨租户审计员 `audit` |
| 人员与角色 | 开通、停用、轮换访问密钥、分配平台角色和租户权限 | 人员管理员 `manageUsers` |
| 租户与权限 | 查看本人获授权的租户和操作权限，切换工作台 | 当前账号 |

侧栏「当前租户」支持按租户 ID 的任意连续片段搜索，忽略大小写。可点选匹配项，或用方向键选中后按 Enter 进入对应工作台。搜索范围为当前账号已获授权的租户。

命令详情中点击「诊断命令」可查看命令时间线。阶段按开始时间排列，保留重复尝试，标记最后观测到的阶段和已采样阶段中耗时最长的一项或多项。若证据不完整，时间线会提示「观测不完整」；命令的执行结果以持久化状态与设备回执为准。

平台监控下方的「查看场景链路图」可放大查看上行遥测、下行命令与告警分析三种架构示意，按 Esc 返回实时监控。

首页遥测支持 6、12、24 小时视图。租户汇总采用同一个数据库快照。服务监控读取 Prometheus 的即时查询，未发现目标显示「暂无样本」。

## 控制台截图

以下截图使用控制台和演示数据。

### 工作台总览

![租户工作台，显示设备数量、遥测趋势、命令统计和服务抓取状态](images/console/overview.webp)

### 设备详情

![设备详情中的 MQTT 接入配置、测点历史与影子入口及最近遥测](images/console/device.webp)

### 命令诊断

![超时命令详情与已观测阶段的诊断时间线](images/console/command-diagnosis.webp)

### AI 告警助手会话

![告警助手展开一条遥测死信，显示来源、分区、偏移和单条重放预览入口](images/console/alert-assistant.webp)

### 平台监控

![平台监控的四项服务抓取状态和场景链路图入口](images/console/monitoring.webp)

### 操作审计

![操作审计按操作人、租户、对象、操作和结果筛选](images/console/audit.webp)

## 场景链路图

从「平台监控」打开「查看场景链路图」即可切换场景。箭头上的数据点演示传递方向，实时抓取状态由平台监控读取。

### 上行遥测

设备通过 EMQX 上报。接入服务先尝试持久化收件，再向 Kafka 发布遥测事件。Worker 消费事件并写入业务库和时序库。

![上行遥测场景图，展示 Modbus 现场采集、MQTT 设备接入和异步写入](images/console/flow-telemetry.webp)

### 下行命令

网关和 Core 创建并派发命令，Worker 通过 EMQX 投递，设备的 ACK 回到 Worker 后写入 PostgreSQL。

![下行命令场景图，展示创建、派发、设备执行与回执](images/console/flow-command.webp)

### 告警分析

Grafana 按联系人配置将原始告警发到钉钉、企业微信、邮件、Slack、Microsoft Teams 或 Webhook，也可用 Webhook 将事件交给 Agent。Agent 从专用队列领取任务，按时间窗取证并保存报告，值班人员从「AI 告警助手」查看报告。Agent 可另行直发钉钉，或将报告交给团队的 HTTPS 通知网关分发，两种方式可以同时启用。[报告投递配置与报文](production-deployment.zh-CN.md#报告-webhook)

![告警分析场景图，展示原始通知、异步取证与报告](images/console/flow-alert.webp)

## 设备工作台

### 产品物模型

在「设备工作台 → 产品物模型」发布租户自己的数值模型。以水表为例，产品 ID 填 `water-meter`，添加 `flowLpm` 测点，单位选 `L/min`，量程按设备手册填写。先发布模型，再用同一产品 ID 注册设备。原生 MQTT 直接上报该字段。Modbus TCP 在接入配置中把寄存器映射到该字段。两台设备可共用历史曲线和阈值规则。

产品发布版本从 1 开始递增。新注册设备绑定当时最新的版本。已注册设备继续使用绑定版本，规则也按版本配置。尚未绑定模型的设备可查看原始 JSON 遥测。储能与虚拟电厂是预置模型，可载入定义后用新产品 ID 发布。

### 储能与虚拟电厂模型

| 产品 ID | 版本 | 测点 |
| --- | --- | --- |
| `energy-storage` | 1 | `soc`、`soh`（%）、`activePowerKw`（kW）、`batteryTemperatureC`（°C）、`availableEnergyKwh`（kWh） |
| `virtual-power-plant` | 1 | `activePowerKw`、`availableUpKw`、`availableDownKw`、`baselinePowerKw`（kW） |

识别的测点必须使用表中单位和数字类型。设备可按采样周期只上报部分字段。工作台显示每个字段的有效范围。接入时将有功功率统一为向外输出为正、输入为负，上下调容量分别使用非负值。站点按产品分别汇总有功功率、可用能量和调节容量。每个测点取各设备最近一次收到的数值，15 分钟内的数值参与求和。每项显示贡献设备数、设备总数和过期设备数。实测为零时显示 0，全部缺失或过期时显示「暂无新值」。

### 设备台账与历史曲线

使用 CSV 导入，每批最多 20 台。同批校验失败或设备冲突时整批回滚。

```csv
deviceId,productId,siteId,secret
battery-01,energy-storage,north-station,<独立设备密钥>
aggregate-01,virtual-power-plant,north-station,<独立设备密钥>
```

每台设备使用独立的 16～72 字节密钥。台账支持按站点和产品筛选、改站点、停用、退役、轮换或吊销密钥。停用或吊销后拒绝新认证和新遥测，并取消尚未取得下发租约的命令。已取得下发租约的命令仍可回执，未收到回执会超时，平台停止重试。密钥轮换从下次认证起使用新密钥，已有 MQTT 连接的断开由 broker 的会话管理负责。

从设备详情打开「测点历史与影子」，按测点查询历史，曲线和 CSV 展示同一时间桶内的平均值与样本数。常规查询使用设备事件时间，告警详情跳转的前后 15 分钟使用服务端接收时间。

### 接入协议与设备影子

在「设备管理」的设备详情中展开「接入配置」即可查看协议。具备设备注册权限的人员可以为普通仪表配置自定义测点、Modbus 单元 ID 和寄存器。「设备与影子」可按设备绑定的物模型选择测点。例如保持寄存器地址 0 的无符号值 815，倍率 0.1，对应 `soc = 81.5 %`。现场采集进程读取映射，使用该设备的 MQTT 身份上传样本。两种协议共用物模型、曲线和业务告警。现场地址与凭据在采集进程上配置。[边缘采集部署](modbus-edge.md)

原生 MQTT 设备支持命令和采样周期影子。具有当前租户写权限的人员保存期望采样周期（1～3600 秒）后，设备按以下步骤同步。主题前缀为 `tenant/{tenant}/device/{device}/`，使用 QoS 1。

1. 启动或重连时先订阅 `shadow-state`，再向 `shadow-get` 发布 `{}`。在线时按需重复拉取。
2. 从返回快照读取 `version` 和 `desired`。应用配置后向 `shadow-report` 发布例如 `{"version":1,"settings":{"reportIntervalSeconds":30}}`。
3. 从 `shadow-state` 接收结果。收到较新的版本时按其期望值重新同步。版本与配置内容一致后，工作台显示「已同步」。

### 业务告警和 Webhook

按产品和已发布版本设置高于阈值、低于阈值或离线规则。同一版本的同一测点可配置一条规则。阈值需持续满足，并有后续样本证明该条件，两个样本间隔超出持续时长时重新计时。离线按服务端最后接收时间评估。收到恢复样本后系统更新告警，值班人员可独立确认并记录处理情况。

命中业务告警后可从详情查看曲线。启用现有 AI 告警助手后，具备诊断权限的人员可分析该告警的结构化信息与附近的数值证据。

为 device-worker 配置 `FLEET_WEBHOOK_TENANT`、`FLEET_WEBHOOK_URL`、`FLEET_WEBHOOK_SECRET` 可把指定租户的触发与恢复事件推送到一个 HTTPS 地址。签名密钥至少 32 字节，通过现有应用 Secret 注入。接收端使用请求正文和 HMAC-SHA256 核对 `X-IoT-Signature`（`sha256=<十六进制>`），使用 `Idempotency-Key` 去重。2xx 表示已接收，失败最多尝试 8 次，发件记录保留 7 天。 每个 Worker 独立轮询待发通知，每轮最多处理 32 条。同一告警的恢复通知等待触发通知送达或耗尽重试。

部署前运行 `migrate` 初始化业务库。网关经 Core gRPC 操作产品物模型、设备台账、影子、接入配置和告警，人员授权与审计使用独立的控制台数据库。

## 初始账号与服务凭据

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
- 用户被授予某租户即有查看权限。`write` 控制下发命令，`diagnose` 控制调用诊断。只读账号可将两项设为 false。仅启用设备查询时可省略 `operator`。`grafanaURL` 可省略；配置后，平台值班员从「平台监控」进入 Grafana，其他用户从侧栏进入；Grafana 自行鉴权。
- 启用诊断时配置已有的 ops-agent 和 management-api 单命令读取凭据。网关默认访问 `http://ops-agent:8084`，也可通过 `CONSOLE_AGENT_URL` 指定。模型、Prometheus 或 Tempo 的可用性在诊断页分别显示。
- 会话有效期八小时，通过 HttpOnly、SameSite=Strict Cookie 传递。对外发布时使用 HTTPS；本机环回地址可用 HTTP。修改 Secret 后滚动更新全部网关副本。移除账号、轮换个人密钥摘要或会话签名密钥，会使对应旧会话失效。静态模式的下发操作记录在网关日志中。启用持久化人员目录后，人员权限和密钥轮换由数据库管理。

## 构建和部署

使用 Node.js 24、pnpm 11.25.0 和项目规定的 Go 工具链。`make build` 会先安装锁定的前端依赖，进行 TypeScript 检查并构建，再将页面嵌入网关二进制。直接使用 `go run ./cmd/management-api` 时，先运行 `make web-build`。

```sh
make build
docker build -t iot-app:3.38 .
kubectl -n iot create secret generic iot-console --from-file=CONSOLE_CONFIG=/path/to/console.json
```

将镜像导入本地节点或推送到集群可访问的仓库，在当前部署 values 中增加 `console.existingSecret: iot-console`，保留原环境参数执行 Helm 升级。该 Secret 只挂到 management-api。单机运行可直接设置进程的 `CONSOLE_CONFIG` 环境变量。

本地网关转发到 18080 后，在浏览器打开 `http://localhost:18080/console/`。使用配置中的人员账号和个人访问密钥登录。前端开发可在 `web/` 执行 `pnpm install --frozen-lockfile` 和 `pnpm dev`，打开 Vite 输出的地址加 `/console/`；开发服务器将控制台 API 请求转发至本机 18080。

## AI 告警助手

获授权的人员登录后可从左侧「AI 告警助手」查看最近 50 条平台告警事件。点击告警标题打开该事件的会话面板。顶部保留事件上下文，首条摘要可展开原始证据与待核实的模型建议。追问携带本次会话最近四轮问答，关闭后清空。模型不可用时仍可查看已有报告。

告警来自 Grafana 的服务级规则，覆盖整个平台。静态账号模式下，在 `CONSOLE_CONFIG.users.<账号>` 设置 `"platformAlerts": true`。启用持久化人员目录后，由人员管理员在「人员与角色」授予「平台值班员」。租户的 `diagnose` 权限用于命令诊断和本租户的设备业务告警分析。

沿用 Grafana Webhook 和独立告警队列，启用 `opsAgent.alerts.enabled`。生成独立的至少 32 字节随机凭据，在 Agent Secret 的 `OPS_ALERT_CONSOLE_TOKEN` 和 `CONSOLE_CONFIG` 的顶层 `alertToken` 配置同一值。轮换后滚动更新两个服务。仅使用控制台接收报告时可以省略两种外部投递渠道的配置。追问使用 Agent 已配置的模型。会话工具选择使用 Chat Completions 的 JSON 对象输出模式；供应商拒绝该参数时，仍可继续文字问答。

在「AI 告警助手」打开一条有报告的告警后，可以直接输入以下请求。设备和命令查询使用会话顶部显示的租户。查询设备或命令时在本条消息中写明完整 ID。

| 请求示例 | 会话结果 |
| --- | --- |
| 查询这条告警时间窗的指标和错误链路 | 重新读取告警时刻前五分钟的 Prometheus 指标和 Tempo 错误链路采样数。死信类规则返回对应的速率指标。 |
| 查询命令 cmd-07 的执行状态 | 显示该租户内的设备、命令 ID 和持久化状态。 |
| 查询设备 meter-07 的采样周期 | 显示期望值、设备已上报值和同步状态。 |
| 把设备 meter-07 的采样周期改为 30 秒 | 具有当前租户写权限时显示预览。核对设备和目标值，再点「确认执行」。 |
| 查看相关日志、检查死信 | 点击告警中的按钮，直接查询已保存事件的五分钟窗口。展开死信可看来源、阶段、分区、偏移及可识别的错误原因。 |
| 设备 meter-07 支持哪些指令？ | 显示该设备绑定版本声明的指令和参数范围。 |
| 给设备 meter-07 下发 capture 指令，参数 samples 为 3 | 设备绑定的物模型版本需声明 capture。核对目标设备和完整 JSON 后确认，会话显示命令 ID 并刷新设备回执状态。 |

在「产品物模型」发布新版本时可添加设备固件支持的指令，指定每个必填参数的整数范围或枚举选项。设备收到的命令载荷形如 `{"action":"capture","parameters":{"samples":3}}`。平台预置模板没有假定设备支持任何指令。

![值班人员确认向演示设备下发 capture 指令后，会话显示参数、命令 ID 和设备回执](images/console/alert-command.webp)

针对死信先修复故障，再展开选中的记录，点击「预览单条重放」核对来源、目标和可能影响。遥测会重新投递到业务主题，命令通知可能触发设备下发，设备 ACK 用于恢复原命令结果。损坏的载荷及无法归属租户的记录仅供查看。网关持久登记 Kafka 集群、主题、分区和偏移；不同会话同时确认同一条记录也只发起一次。若网关中断或未收到投递确认，会话提示核实结果，此时应检查下游记录和重放登记。批量 CLI 使用独立的消费进度，请避免对同一行同时进行人工 CLI 重放。

日志按钮需要 Helm 参数 `console.podLogs=true`。网关读取命名空间内告警服务当前 Pod 的日志，只展示时间、Pod、可识别的事件和错误类别。Pod 已替换或日志已轮转时，窗口可能为空。死信查询需要网关可连 `KAFKA_BROKERS`；每次最多检查 16 个分区、128 条消息，显示 25 条。重放还需要持久化控制台库，运行账号需要 `console_dlq_replays` 的 SELECT、INSERT 以及 UPDATE(completed_at) 权限。

采样周期修改适用于已启用、凭据有效的 MQTT 设备，周期范围 1～3600 秒。确认在五分钟内有效，绑定当前用户、租户、告警和影子版本。配置有变时需要重新预览。成功后会话显示「平台已保存」，并在一分钟内轮询设备回报，之后可手动刷新。只有设备回报的版本和值与期望一致才显示「已同步」。启用人员库时，「操作审计」记录确认人、租户、设备和请求结果。

![值班人员确认修改采样周期后，会话显示模拟设备已同步为 30 秒](images/console/alert-action.webp)

## 启用持久化人员目录和操作审计

1. 在业务库所在的 PostgreSQL 实例中新建控制台库，或使用单独的实例。两个连接串可以共用主机和端口，分别指定库名和运行账号。使用库所有者执行 `psql "$OWNER_DSN" -v ON_ERROR_STOP=1 -f deploy/console/access.sql`。为网关创建运行账号，授予该库的 CONNECT、schema 的 USAGE、`console_accounts` 的 SELECT/INSERT/UPDATE、`console_audit` 的 SELECT/INSERT 和 UPDATE(finished_at,http_status,command_id,target,changes)，以及 `console_audit_id_seq` 的 USAGE 权限。
2. 将运行账号 DSN 写入控制台 Secret 的 `CONSOLE_DB_DSN`。在 `CONSOLE_CONFIG.users` 中为指定的初始管理员显式设置 `"manageUsers":true`。查看审计需另授 `"audit":true`。启用 Helm 的 `console.managedAccess=true` 并沿用 `console.existingSecret`。单机部署设置同名环境变量。
3. 首次启动时，网关在一个事务中导入配置账号并记录初始授权。多个副本共享该数据库。后续重启保留目录里的变更；已有目录允许从 Secret 移除初始 users。签名密钥和各租户服务凭据继续由 Secret 管理。
4. 人员管理员在「人员与角色」开通账号、选择授权租户和操作权限。平台值班员、审计员和人员管理员是三个可组合的固定角色，授权范围跨租户。保存前通过组织的凭据管理渠道交付个人密钥，数据库只保存摘要。管理员修改本人授权需由另一名管理员操作。
5. 权限、密钥或停用状态变更后，旧会话在任意副本的下一次请求都会失效。两个管理员同时编辑同一版本时，后保存者会收到冲突提示，需要刷新重新核对。

在「操作审计」中，将鼠标移到「授权变化」或用 Tab 聚焦即可对照变更前后的账号状态、角色和租户权限。触屏点按可查看，点空白处关闭。

审计覆盖通过控制台进行的注册设备、下发/诊断命令、告警追问，以及人员开通和权限、密钥、状态变更。直接调用业务 API、集群命令和旧版文本日志属于各自的记录范围。人员变更与成功审计在同一事务提交；跨服务操作先登记意图，完成后记录 HTTP 结果。网关意外中断时，「待确认」保留原始记录供核查。命令下发成功表示网关受理，设备执行结果见命令中心。审计保存操作标识、结果与授权差异，密钥、命令载荷与会话正文不入库。管理员应按组织留存策略管理审计库。
