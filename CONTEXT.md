# IoT Platform Context

## Runtime architecture

The [service architecture](docs/images/architecture.svg) shows deployment boundaries and dependencies. The [runtime flows](docs/images/platform-flows.svg) and [command lifecycle](docs/images/command-cycle.svg) trace interactions across those services. The [console guide](docs/console.md) includes screenshots for the workspace and the telemetry, command, alert and OTA scenarios. The Vue console is served by management-api at `/console/`. Managed access optionally stores personnel, tenant grants and console audit events in a dedicated PostgreSQL database that can share the business database instance. Authorization changes invalidate previous sessions on every gateway replica. The landing page reads tenant-wide 24-hour aggregates from Core and uses a separately authorized Agent query for service target counts. Operator sessions authorize tenant-scoped reads, command creation and diagnostics. The optional `ops-agent` is an independent Helm Deployment and ClusterIP service. A command diagnosis combines tenant-authorized command state, worker scrape health and sampled command spans; model advice is optional. Grafana can also send service alerts to the agent. A dedicated PostgreSQL queue drives time-window evidence collection and optional report delivery to DingTalk and HTTPS webhooks. Platform operators open reports in the console using their platform alert permission. The gateway authenticates to the Agent with a dedicated service credential. It can read current Pod logs for the alert window when Kubernetes log access is enabled, and inspect dead letters in Kafka. The gateway checks the selected tenant’s write grant and requires operator confirmation before calling Core to update a sampling interval or create a model-defined MQTT command. For a single dead-letter replay it claims the exact record in the console database before publishing to Kafka or restoring an acknowledgement through Core. The queue can also publish reports to the console alone. Grafana sends the original notification independently through its configured contact point, for example to WeCom, email, Slack or DingTalk. Prometheus, Tempo and inference run outside the application release.

Core owns product measurements, tenant-scoped device identities, and per-device access profiles. The gateway calls DeviceAccessService for protocol configuration and FleetService for device operations, product models, history, and rules on the same Core gRPC connection. Devices bind the latest published model at registration. Device and rule versions stay pinned. The built-in storage, VPP and connected-vehicle templates are available alongside tenant-defined products. The edge collector persists its last validated profile and queues samples per device until the device API confirms receipt or permanent model rejection. It releases rejected samples and reports the reason. Historical uploads populate history without changing current state. A site-local `modbus-edge` process reads its authenticated register mapping, polls the configured TCP endpoint and sends model measurements to the existing MQTT ingress. Native MQTT devices also support command results and versioned shadow synchronization.

The fleet workspace offers device shadows, numeric history, and tenant business alarms. The energy site view uses the built-in storage and VPP templates. Site totals only include measurements received during the current site assignment and activation period. Each metric reports fresh and stale device counts. Device charts and CSV exports share the [numeric history query](docs/console.md#设备台账与历史曲线). The device worker evaluates offline rules and delivers signed alarm webhooks from the business database outbox. A tenant writer can requeue an exhausted event through the console and Core. The worker uses the original event ID when sending it again. See the [fleet workspace guide](docs/console.md#设备工作台).

Core also owns the InsightService. The insights package forecasts device-bound numeric measurements and optionally schedules storage. PostgreSQL stores version-checked profiles and immutable run snapshots. The console reads and writes these through tenant-authorized routes. Core and the alert assistant share the languageModel endpoint, model name, and credential. The vehicle assistant in Core uses the same language model for single-vehicle questions. Core computes daily telemetry summaries and an optional trip-end charge estimate from observed energy use per kilometre. The time-series forecast provider is configured separately. See [measurement insights](docs/measurement-insights.md).

Core also coordinates firmware releases for devices whose bound product model declares OTA support. The optional SeaweedFS stack stores firmware separately from verified telemetry archives. Terminals read binaries through the HTTPS download endpoint. The IoT PostgreSQL database holds immutable signed manifests, rollout batches and per-device results. The existing command dispatcher notifies eligible devices, which claim work over authenticated HTTPS and report the running version after reboot. [OTA integration](docs/ota.md)

## Domain Terms

- Tenant: 逻辑租户，是设备、遥测、命令和 topic 的隔离维度。
- Device: 租户下的设备，用 `tenantId` + `deviceId` 唯一标识。
- Telemetry: 设备通过 MQTT 上报的测点数据。接入服务写入 PostgreSQL 收件记录并发布 Kafka 事件，Worker 完成 TDengine 写入并回写完成标记。
- Command: 平台下行命令，先写入 PostgreSQL 状态，再通过 Kafka/device-worker 投递到 MQTT。
- ACK: 设备对命令的执行结果（acked/failed、errorCode、payload），状态、结果和审计原子持久化，运行时 topic 为 `tenant/{tenantId}/device/{deviceId}/ack`。
- Envelope: MQTT 上行消息的 JSON 外壳，包含 `msgId`、`tenantId`、`deviceId`、`ts`、`type`、`version` 和 `payload`。
- IoT Core: 核心业务 gRPC 服务，负责租户、设备、遥测、命令和 ACK 的业务行为。
- Management API: 对外 REST 网关。在 Kubernetes 中通过无头服务 `dns:///iot-core-grpc:9001` 发现就绪的 Core Pod，按 RPC 轮询。
- Telemetry Ingestor: MQTT 遥测接入服务，校验信封与设备标识，持久化收件记录并向 Kafka 发布事件。
- Device Worker: Kafka 消费和下行处理模块，按租户、设备和消息 ID 读取 PostgreSQL 收件记录，缺失时恢复收件，随后完成 TDengine 写入。它也负责命令投递和 ACK 更新。
- Demo: 本地造流模拟器，负责创建多租户多设备拓扑、发布 telemetry、创建 command 并回 ACK。

## Runtime Terms

- External dependencies mode: 默认 Helm 部署模式，应用 Pod 连接 Docker Desktop 或外部 PostgreSQL、Kafka、EMQX、TDengine。
- Application release: Helm release 中的 `management-api`、`iot-core`、`telemetry-ingestor`、`device-worker` 业务服务。

## Code dependencies

Arrows show Go imports and interface implementations. For message direction, see the [runtime flows](docs/images/platform-flows.svg) and the [command sequence](docs/images/command-cycle.svg).

```mermaid
flowchart LR
    Core["core · gRPC composition"] --> Dispatch["command/application"]
    Core --> OTA["ota · gRPC"]
    OTA --> Rollouts["ota/application"]
    Rollouts --> Policy["ota/domain"]
    Store --> OTAPG["ota/postgres"]
    OTAPG -. implements .-> Rollouts
    Core --> Insights["insights · gRPC and snapshot encoding"]
    Insights --> Records["insights/domain"]
    Store --> ForecastPG["insights/postgres"]
    ForecastPG --> Records
    Core --> Views["readmodel · query contracts"]
    Bootstrap["bootstrap · explicit wiring"] --> Store["pgstore · transaction coordination"]
    Bootstrap --> Runtime["pipeline · MQTT and Kafka handlers"]
    Runtime --> Sink["telemetry · Sink"]
    Writer["telemetry/tdengine"] -. implements .-> Sink
    Writer -. implements .-> History["pgstore · HistoryReader"]
    Store --> History
    Store --> Views
    Dispatch --> Rules["command · state and policy"]
    Dispatch --> Ports["DispatchStore and Publisher"]
    Store -. implements .-> Ports
    Publisher["pipeline · Kafka publisher"] -. implements .-> Ports
    Store --> Dispatch
    Store --> DeviceChanges["device/application"]
    DeviceChanges --> DeviceRules["device · registration, lifecycle and access"]
    Store --> AlarmChanges["alarm/application"]
    AlarmChanges --> AlarmRules["alarm · rule binding"]
    Store --> SQL["command/postgres"]
    SQL --> Rules
    Store --> Adapters["Device, telemetry, alarm and energy PostgreSQL adapters"]
    Adapters --> Domains["Device, telemetry, alarm and energy rules"]
```

Core receives separate tenant, device, command and telemetry ports. The query and write paths share storage. Command retries compare device, JSONB payload and TTL under a tenant-scoped key. A matching retry returns the original command even after device withdrawal. Only the insert winner writes the creation event. Device withdrawal, OTA cancellation, alarm handling and revocation of pending commands share one transaction. An admitted command can still receive its device result.

The Insights domain computes storage schedules and compares energy costs at local hourly rates. Reading a forecast or comparing historical results does not create a new snapshot. Generating a forecast persists the result. The telemetry transaction still records the receipt, updates eligible live state and evaluates alarms together.

## Module Ownership

- `internal/contracts`: 外部契约和领域约束，包括 topic、Envelope、命令状态值、REST 响应形状（`CommandResponse`）。发布的 [MQTT Schema](docs/mqtt-envelope.schema.json) 由服务嵌入并通过 HTTP 提供。
- `internal/productmodel`: 通用数值物模型、测点与指令参数校验、预置行业模板。
- `internal/edge` 保存现场配置与待确认样本，负责按平台回执补传和回收队列。`internal/protocol/modbus` 负责寄存器采集。
- `internal/ota` 处理设备鉴权、固件验签和 RPC 转换。`ota/application` 为批次创建、控制、设备领取和结果上报分别编排事务，`ota/domain` 决定计划是否合法、批次何时推进及设备安装结果能否接受。`ota/postgres` 负责领取、锁定、持久化和关联命令撤销。
- `internal/insights` 处理测点预测、车辆分析及快照编解码。`insights/domain` 按站点时区确定历史窗口、可用数据截止点和预测基线，并根据站点分时电价计算储能计划与电费。`insights/postgres` 保存版本化配置及不可变预测快照，查询车辆告警。`pgstore` 负责在时序数据与原始记录之间选择历史读取路径。
- `internal/core`: Kratos v3 gRPC 服务装配与协议转换。
- `internal/opsagent`: 租户鉴权、固定只读诊断工具、证据汇总、可选模型建议，以及 Grafana 告警队列和钉钉与 HTTPS Webhook 报告投递。
- `internal/adminapi`: Kratos v3 HTTP 网关和 Core 客户端，负责 HTTP 到 gRPC 的协议转换。双向 TLS 配置在 `internal/infrastructure/rpctls`。
- `internal/managementwire` 让控制台与管理 API 共用 Core 调用、请求参数和响应格式，各入口独立鉴权。
- `internal/device` 校验设备变更及接入版本。单台注册和批量导入共用 `device/application` 的物模型绑定、设备创建与离线状态初始化流程，任一步骤失败都会回滚整个事务。该应用层也协调协议切换、停用、凭据撤销和退役。只有退役会关闭活动告警。
- `internal/command` 管理有效期、命令状态转换与回执判定。`command/application` 通过事务和发布接口协调幂等创建、派发、到期扫描、结果登记及故障恢复。
- 设备、命令、遥测、告警和能源模块的 PostgreSQL 适配器位于各自的 `postgres` 子包。运行 `scripts/check-domain-deps.sh` 可检查领域规则是否反向调用应用服务、领域和应用层是否依赖传输或存储实现，以及存储适配器是否反向依赖服务层或生成的 RPC 类型。
- `internal/telemetry` 负责遥测校验、收件去重、在线状态与最新测点写入、时序补写租约、归档校验和留存清理。原始遥测列表查询由 `telemetry/postgres` 实现。`internal/energy` 按当前站点归属汇总能源测点。
- `internal/alarm` 负责阈值和离线告警计算、事件入队，`alarm/application` 在替换前绑定并校验规则的物模型版本，`internal/notification` 负责签名 Webhook 投递。
- `internal/pgstore` 协调跨领域 PostgreSQL 事务，管理收件、命令和死信发件箱的持久化。`internal/readmodel` 定义查询结果、游标、分页规则和响应字节预算。
- `internal/pipeline` 编排 MQTT 收件、Kafka 发布与消费、Worker 回执和时序补偿。通过接口使用发件箱和时序存储。`internal/telemetry/tdengine` 实现批量写入和历史查询。
- `internal/httpkit` 提供服务健康检查、鉴权和请求日志。`internal/managementroute` 解析管理路径与参数，`internal/instrument` 记录服务指标。
- `internal/iam` defines tenant permissions, preset bundles and required read access. The gateway and Vue console share its permission catalog. Platform roles are independent of tenant roles.
- `internal/console` provides authenticated console routes and serves the Vue console. Vue pages live under `web/src/features/` by workspace, including devices, commands, fleet operations, access management and platform monitoring.
- `internal/bootstrap`: Core、接入服务和 Worker 共用的 PostgreSQL 与 Kafka 启动配置，以及接入服务和 Worker 的运行时装配。
- `internal/observability`: 跨服务的结构化日志、请求 ID 传播、追踪配置及导出器生命周期。
- `internal/demo`: Demo 造流运行时和模拟业务。
