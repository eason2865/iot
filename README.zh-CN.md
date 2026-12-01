# IoT Platform 3.15

[English](README.md) | 简体中文

设备运维控制台由 management-api 在 `/console/` 提供，提供租户数据看板、设备注册与遥测查询、命令筛选、回执及 AI 诊断。平台监控展示四项服务的 Prometheus 抓取状态。平台值班人员可从侧栏「AI 告警助手」查看取证报告并追问。启用人员目录后可在页面开通账号、调整授权并查询操作审计。构建需要 Node 24 和 pnpm 11.25。[人员账号与部署](docs/console.md)

<p align="center">
  <img src="docs/images/architecture.zh-CN.svg" alt="IoT 平台架构：设备链路、控制台和告警分析" />
</p>

<p align="center">
  <img alt="Go version" src="https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white" />
  <img alt="License" src="https://img.shields.io/badge/License-Apache_2.0-blue.svg" />
</p>

Go-zero + gRPC + protobuf + EMQX + Kafka + TDengine + PostgreSQL 的物联网平台骨架，面向设备接入、遥测采集、命令下发、状态查询和多租户管理。

这是一套已经把物联网关键闭环打通的开源基础设施，重点能力包括：

- 核心业务微服务 `iot-core`
- `management-api` 作为 go-zero REST 网关，统一对外提供 API
- `iot-core` 通过 gRPC + protobuf 暴露核心业务，`management-api` 通过固定 gRPC endpoint 访问
- `telemetry-ingestor` 负责 MQTT 接入、标准化和事件解耦
- `device-worker` 负责时序落库、业务状态更新和命令投递
- `demo` 负责多租户多设备造流和 ACK 回执，适合联调和压测

## 运维诊断

诊断已超时的命令时，如果首次搜索只返回早期阶段，Agent 会按命令 ID 单独查询 `command.timeout`。若仍查不到超时阶段，接口保留已采样的阶段，并将追踪状态标为 `partial`。

3.1 支持 Grafana 告警自动分析。触发或恢复时，Agent 按服务和时间窗查询指标及错误链路，异步发送钉钉补充通知；原始告警继续由 Grafana 直接发送。[启用与验证](docs/production-deployment.zh-CN.md#grafana-自动告警分析)

3.0 新增独立的 `ops-agent`。运维人员提交租户、命令 ID 和可选问题，Agent 通过 management-api 查询持久化状态，通过 Prometheus 查询命令最后更新时间的 worker 抓取状态，并通过 Tempo 查询同一命令的阶段与耗时。接口分别返回已确认事实、来源状态和可选的模型建议。开启诊断无需修改设备固件。

```bash
kubectl -n iot port-forward svc/ops-agent 18085:8084
# 在另一个终端中，使用属于该租户的运维令牌
curl -fsS -X POST "http://localhost:18085/api/v1/tenants/$TENANT_ID/commands/$COMMAND_ID/diagnoses" \
  -H "Authorization: Bearer $OPS_OPERATOR_TOKEN" -H 'Content-Type: application/json' \
  -d '{"question":"命令在哪一步超时？"}'
```

`opsAgent.enabled` 默认关闭。启用步骤、独立 Secret、模型连接和 Tempo 配置见[生产部署指南](docs/production-deployment.zh-CN.md#运维-agent-30)。本地部署脚本接受 `IOT_VALUES_FILE`。本地 Tempo 可通过 `docker compose -f monitoring/docker-compose.yml --profile tracing up -d tempo` 启动，默认只向本机开放 3200（查询）和 4317（OTLP/gRPC）。[接口契约](docs/api-contract.md#ops-agent-30)

## 一图看懂

<p align="center">
  <img src="docs/images/command-cycle.zh-CN.svg" alt="命令下发、回执和运维诊断时序" />
</p>

## 控制台预览

![工作台总览，展示租户设备、遥测趋势、命令和服务抓取状态](docs/images/console/overview.webp)

[查看关键页面截图](docs/console.md#控制台截图) · [查看三种场景链路图](docs/console.md#场景链路图)

## 核心特性

- 设备接入链路：MQTT -> EMQX -> Go `telemetry-ingestor`
- 核心服务拆分：`management-api` 负责 REST 网关，`iot-core` 负责核心业务
- 服务调用：`management-api` 在 Kubernetes 内通过 `iot-core:9001` Service DNS 访问核心服务
- 异步解耦：遥测、命令和事件统一进入 Kafka
- 双存储分工：TDengine 保存时序数据，PostgreSQL 保存业务元数据和当前态
- 命令闭环：创建、下发、ACK、状态机更新
- 命令可靠投递：数据库领取租约、发布确认、超时扫描、UUIDv7 命令 ID、ACK 事件审计
- 失败消息进入 `iot.dlq`，可通过 `dlq-replay` 按批次审核后重放；每次死信写入按 stage 计入 `iot_dlq_publish_total`，积压由 `KAFKA_DLQ_RETENTION_MS` 约束，另有两条 Grafana 规则分别对“出现死信”和“死信写入失败”告警
- EMQX 通过 `iot-core` HTTP 回调认证设备 bcrypt 密钥并下发租户级 MQTT ACL
- 管理 API 除健康检查和契约端点外均要求 Bearer Token
- TDengine 使用设备子表 + 租户/设备 Tags；完整长载荷保存在 PostgreSQL JSONB，时序库仅存哈希和索引字段
- 多租户隔离：`tenantId` 贯穿 topic、消息、存储和查询
- 标准契约：提供 MQTT JSON Schema、gRPC proto 和数据库迁移脚本
- 本地可运行：默认可以连接本机 Docker 的 PostgreSQL / Kafka / EMQX / TDengine

## 当前实现

- 8 个运行入口：`cmd/ops-agent`、`cmd/management-api`、`cmd/iot-core`、`cmd/demo`、`cmd/telemetry-ingestor`、`cmd/device-worker`、`cmd/dlq-replay`、`cmd/migrate`，另有 2 个 E2E 测试工具（`cmd/e2eclient`、`cmd/e2espoof`）
- `management-api` 使用 go-zero REST，`iot-core` 使用 gRPC + protobuf
- 本地 Docker 编排不再包含业务服务发现组件
- PostgreSQL 新库初始化脚本为 `migrations/001_init.sql`。
- 1 份 MQTT 消息 Schema：`docs/mqtt-envelope.schema.json`
- 已包含基础测试，`go test ./...` 可直接运行

## 观测

- 四个业务服务和 demo 暴露 `/metrics`
- `management-api` 的访问日志仅记录方法、路由模板、状态码、耗时和请求 ID，不记录请求/响应正文、请求头、查询参数或任意 panic 内容；核心 RPC 统计日志也不记录请求正文。
- 业务服务启动时开启 OpenTelemetry trace agent，默认写到 `/tmp/<service>-traces.log`。单文件最多 8 MiB，保留 `.1`/`.2` 两个备份，每个服务合计最多 24 MiB；启用轮转时丢弃这些路径中原有的超限文件。轮转失败或单条 trace 超限时导出失败，不继续追加突破上限。Helm 保留可写的 128Mi 临时卷，Pod 重建后本地 trace 丢失；长期保留请配置外部 OTLP exporter。根 span 默认采样率为 0.1，子 span 保留父级采样决定；`/healthz`、`/readyz`、`/metrics` 及就绪检查到核心的 RPC 不产生 trace。
- HTTP 请求会自动补 `X-Request-Id`，并透传到 `management-api -> iot-core` 的 gRPC 调用
- `demo` 发往 `management-api` 的请求会带上 request id 和 trace 上下文，便于串联压测/联调链路
- 标准输出日志已切换为结构化 JSON，便于在容器和本地直接检索
- 可通过以下环境变量调整 tracing：
  - `OTEL_DISABLED=true`
  - `OTEL_BATCHER=file|jaeger|zipkin|otlpgrpc|otlphttp`
  - `OTEL_ENDPOINT=/tmp/iot-traces.log`
  - `OTEL_SAMPLER=0.1`（默认，设为 `1.0` 全量采样根 span，合法范围 0–1）

命令追踪使用 span 属性 `iot.command.id` 关联采样到的命令。创建事务保存 W3C `traceparent`，dispatcher 领取命令后继续该 trace，并通过 Kafka 消息头传给 worker。设备按照原协议回传 `commandId`，服务端从 PostgreSQL 恢复创建时的上下文，所以不同副本处理下发、ACK 或超时也能关联。设备命令内容与 ACK payload 均不写入 span。

查询一条命令时，`command.dispatch` 的 `iot.command.age_at_dispatch_ms` 为创建到本次派发的总时间（重试时包含此前尝试），`command.kafka.consume` 的 `iot.command.kafka_age_ms` 为消息时间戳到消费的时长。`command.mqtt.publish` 衡量发布至 broker 确认的耗时。对于已进入 sent 的命令，`command.ack` 或 `command.timeout` 的 `iot.command.ack_wait_ms` 表示从服务端记录已发送到收到回执或判定超时的时长。设备在 sent 写入前回执时只记录 ACK。早期故障恢复会产生 `command.requeued` 或 `command.failed`。

四个业务 Deployment 共用 Helm 的 `tracing.batcher`、`tracing.endpoint`、`tracing.sampler` 和 `tracing.httpSecure`。已有 OTLP 接收端时把 batcher 设为 `otlphttp`，endpoint 填 `主机:端口`，HTTPS 设 `httpSecure=true`。更新配置后滚动重启 Pod。默认仍写本地文件，根采样率为 10%；联调时可临时将 sampler 设为 1。使用独立迁移角色的部署需在更新服务前运行本版本的 `cmd/migrate`。

## 快速开始

### 1. 启动依赖

本项目默认面向本机 Docker 环境。你需要先准备：

- PostgreSQL
- Kafka
- EMQX
- TDengine

### 2. 配置环境变量

可以从示例文件开始：

```bash
cp .env.example .env
set -a
. ./.env
set +a
```

默认连接配置如下：

```bash
export POSTGRES_DSN=postgres://iot:iot123@localhost:5432/iot?sslmode=disable
export KAFKA_BROKERS=localhost:9092
export EMQX_URL=tcp://127.0.0.1:1883
export TDENGINE_DSN=root:taosdata@http(127.0.0.1:6041)/iot
export IOT_CORE_ENDPOINTS=127.0.0.1:9001
export IOT_CORE_LISTEN_ON=:9001
```

可选的 topic 和客户端标识配置：

```bash
export KAFKA_TELEMETRY_TOPIC=iot.telemetry
export KAFKA_COMMAND_TOPIC=iot.command
export EMQX_TOPIC_FILTER=tenant/+/device/+/telemetry
export EMQX_TELEMETRY_INGESTOR_CLIENT_ID=iot-telemetry-ingestor
export EMQX_DEVICE_WORKER_CLIENT_ID=iot-device-worker
export DEVICE_WORKER_TENANT_IDS=   # optional CSV allowlist; empty = all tenants
export TDENGINE_TABLE=telemetry_v2
export TDENGINE_WRITE_TIMEOUT=5s
export KAFKA_DLQ_TOPIC=iot.dlq
export KAFKA_TOPIC_REPLICATION_FACTOR=1     # 生产：>= 3
export KAFKA_TOPIC_MIN_INSYNC_REPLICAS=1    # 生产：>= 2，否则 acks=all 等价于 acks=1
export KAFKA_DLQ_RETENTION_MS=604800000     # 死信可重放保留时长
export MANAGEMENT_API_TOKEN=change-me
export EMQX_INTERNAL_PASSWORD=change-me
```

监听地址默认是 `:8080`，也可以通过以下变量覆盖：

```bash
export PORT=8081
# 或者
export LISTEN_ADDR=:8081
```

### 3. 启动服务

```bash
go run ./cmd/iot-core
go run ./cmd/management-api
go run ./cmd/demo
go run ./cmd/telemetry-ingestor
go run ./cmd/device-worker
```

常用开发命令：

```bash
make fmt-check
make test
make build
```

## API

健康检查与契约文件：

- `GET /healthz`
- `GET /schemas/mqtt-envelope.json`

除上述健康检查和契约端点外，管理 API 请求必须携带 `Authorization: Bearer <MANAGEMENT_API_TOKEN>`。

核心业务接口：

- `POST /api/v1/tenants`
- `GET /api/v1/tenants`
- `POST /api/v1/tenants/{tenantId}/devices`
- `GET /api/v1/tenants/{tenantId}/devices`
- `GET /api/v1/tenants/{tenantId}/devices/{deviceId}`
- `GET /api/v1/tenants/{tenantId}/devices/{deviceId}/status`
- `POST /api/v1/tenants/{tenantId}/devices/{deviceId}/telemetry`
- `GET /api/v1/tenants/{tenantId}/devices/{deviceId}/telemetry`
- `POST /api/v1/tenants/{tenantId}/devices/{deviceId}/commands`
- `GET /api/v1/tenants/{tenantId}/devices/{deviceId}/commands`
- `GET /api/v1/tenants/{tenantId}/commands`
- `GET /api/v1/tenants/{tenantId}/commands/{commandId}`
- `POST /api/v1/tenants/{tenantId}/devices/{deviceId}/commands/{commandId}/acknowledgements`

管理 API 统一使用租户资源路径。`tenantId` 不再放 Query/Body，已有设备的 `deviceId` 也只从路径读取；创建设备时 Body 提供新 `deviceId`。鉴权和业务共用同一份路径参数，租户 Token 可以列出本租户设备。

列表使用 `pageSize`（默认50，显式1–100）和不透明 `cursor`，响应 `{ "items": [], "nextCursor": "" }`。遥测支持 `startTime/endTime/type/sort`；命令支持 `deviceId/status/startTime/endTime/sort`。时间为带时区的 RFC3339、最多毫秒精度，范围左闭右开；遥测按设备事件时间、命令按创建时间，默认倒序。重复、未知、空值或编码错误的 Query 返回400；游标必须沿用原过滤范围。

ACK Body 为 `{ "status": "failed", "errorCode": "MOTOR_BLOCKED", "payload": {"reason":"jammed"} }`，状态仅允许 `acked/failed`，结果写入后可在命令的 `result` 读取。相同结果幂等，冲突结果409。MQTT ACK 同样必须带状态，DLQ重放保留结果。

完整路由、JSON字段、限制、时间边界和部署说明见 [API契约](docs/api-contract.md)。REST以`internal/adminapi`为准，不单独维护OpenAPI。

## 架构速览

- **上行遥测。** 设备通过 EMQX 上报。接入服务校验消息，先尝试写入 PostgreSQL 收件记录，再发布 Kafka 事件。Worker 消费遥测并写入 TDengine，也会扫描未完成的收件记录补写。
- **下行命令与回执。** 网关通过 gRPC 调用 iot-core。Core 在 PostgreSQL 领取派发租约，再将命令发布到 Kafka。Worker 经 EMQX 下发并保存设备回执。超过回执截止时间的命令由 Core 标记为超时。
- **租户控制台。** 浏览器从 management-api 的 `/console/` 进入，按人员账号的租户授权访问设备和命令。启用持久化人员目录后，人员和操作审计存入独立的 PostgreSQL 库。
- **运维与告警分析。** 可选的 ops-agent 经管理网关读取命令状态，查询 Prometheus 和 Tempo 获取证据。Grafana 可将告警发送至 Agent 专用队列。值班人员可在 AI 告警助手查看报告并追问，也可配置钉钉补充通知。

## Demo 模拟器

`cmd/demo` 是一个独立的模拟服务，启动后会自动：

- 按配置创建多租户和多设备拓扑
- 随机发布 telemetry 到 MQTT
- 随机向 `management-api` 创建 command 请求
- 订阅各租户 command topic，并自动回 ACK

常用环境变量：

```bash
export DEMO_MANAGEMENT_API_URL=http://127.0.0.1:8080
export DEMO_MQTT_URL=tcp://127.0.0.1:1883
export DEMO_TENANT_COUNT=5
export DEMO_DEVICES_PER_TENANT=10
export DEMO_TENANT_PREFIX=demo
export DEMO_PRODUCT_ID=product-demo
export DEMO_TICK_INTERVAL=250ms
export DEMO_TELEMETRY_BURST_MIN=1
export DEMO_TELEMETRY_BURST_MAX=5
export DEMO_COMMAND_BURST_MIN=1
export DEMO_COMMAND_BURST_MAX=3
```

启动后会额外暴露 `GET /healthz`，方便 K8s readiness/liveness 探针使用。

## Topic 约定

建议统一使用以下前缀：

```text
tenant/{tenantId}/device/{deviceId}/...
```

常用 Topic：

- 上行遥测：`tenant/{tenantId}/device/{deviceId}/telemetry`
- 下行命令：`tenant/{tenantId}/device/{deviceId}/command`
- ACK 回执：`tenant/{tenantId}/device/{deviceId}/ack`

## 消息模型

平台默认使用 JSON Envelope，便于设备联调、日志排查和协议演进。

`msgId`、`tenantId`、`deviceId`、`type` 限 1–64 个 UTF-8 字节，`version` 限 1–32 字节，均拒绝控制字符。租户/设备标识还拒绝首尾空白、`/`、`#` 和 `+`，topic 构造时原样保留标识。租户 ID 额外禁用 `:`，用于分隔 MQTT 用户名 `tenantId:deviceId`；设备 ID 仍允许冒号。已有含冒号的租户需单独迁移标识，本次不自动改名。非法输入在 REST 返回 HTTP 400，在 MQTT 接入进入 DLQ。历史非法字段仍保留在 PostgreSQL 且不标记写入完成，但不会阻塞后续合法遥测的补偿。JSON Schema 的 `maxLength` 按字符计数，服务端另外强制校验字节上限。

必备字段：

- `msgId`
- `tenantId`
- `deviceId`
- `ts`
- `type`
- `version`
- `payload`

建议字段：

- `traceId`
- `productId`
- `region`
- `seq`
- `schemaVersion`

示例：

```json
{
  "msgId": "b7a0d8c8-4f8b-4b1e-9d7d-3ad4d7fe1d2a",
  "tenantId": "t1",
  "deviceId": "d1",
  "ts": 1717670000000,
  "type": "telemetry",
  "version": "v1",
  "traceId": "trace-001",
  "payload": {
    "temp": 23.4,
    "humi": 60.1
  }
}
```

完整 Schema 请查看 [docs/mqtt-envelope.schema.json](docs/mqtt-envelope.schema.json)。

## 项目结构

```text
iot/
├── cmd/
│   ├── ops-agent/           # 租户命令只读诊断
│   ├── management-api/      # 查询与管理 API
│   ├── iot-core/            # 核心业务 gRPC 服务
│   ├── demo/       # 随机造流与 ACK 的模拟器
│   ├── telemetry-ingestor/  # MQTT 接入与事件解耦
│   ├── device-worker/       # Kafka 消费、落库和下行处理
│   ├── migrate/             # 初始化数据库结构
│   ├── dlq-replay/          # DLQ 检查与重放工具
│   └── e2eclient/ e2espoof/ # 端到端测试客户端（不部署）
├── internal/
│   ├── opsagent/   # 诊断工具与可选模型适配
│   ├── adminapi/   # REST 网关，负责 HTTP 到 iot-core 的转换
│   ├── bootstrap/  # 启动装配
│   ├── contracts/  # topic、envelope、状态机、REST 响应和 Schema 契约
│   ├── core/       # 核心业务 gRPC 服务实现
│   ├── demo/       # 造流模拟器运行时
│   └── platform/   # 仓储、消息、指标、device-worker、MQTT/TDengine 适配，以及测试用 REST harness
├── charts/iot/     # Helm 部署清单
├── migrations/     # 数据库迁移
├── proto/          # iot-core protobuf 契约
├── monitoring/     # 本地 Prometheus、Grafana 和可选 Tempo 的配置
└── docs/           # MQTT Schema（唯一源，经 docs/contracts.go embed）、生产部署指南和 ADR
```

## 文档

文档按用途分层，避免维护多份重复架构说明：

- [生产部署指南](docs/production-deployment.zh-CN.md)：生产拓扑、部署边界、长连接、扩容和灾备基线
- [EMQX 长连接集群清单](deploy/emqx/README.zh-CN.md)：EMQX Operator、本地单节点和生产多节点配置
- [MQTT Envelope Schema](docs/mqtt-envelope.schema.json)：MQTT 消息机器契约
- [架构决策记录](docs/adr/)：关键架构决策，不重复编写完整方案
- [初始化迁移](migrations/001_init.sql)：PostgreSQL 初始化结构

## 本地 Helm + Docker 部署

当前推荐的本地形态是：

- Docker：PostgreSQL / Kafka / TDengine / Prometheus / Grafana / demo，以及访问 Kubernetes 服务的转发器
- Kubernetes：`management-api` / `iot-core` / `telemetry-ingestor` / `device-worker`、按需启用的 `ops-agent`，以及独立 `emqx` 命名空间中的 EMQX 集群

Prometheus 和 Grafana 是 IoT 全链路的观测层，但在本地刻意作为 Docker Compose 独立服务运行，而不是随业务 Helm release 发布。Prometheus 通过 Kubernetes API（`kubernetes_sd`，role `pod`）发现 `iot` 命名空间下的所有 Pod，并经由 apiserver pod proxy 逐副本抓取 `metrics` 端口，多副本服务不再有单 Pod 盲区；这样可以在重新部署业务服务时保留监控配置与历史数据。

本地与生产都通过 EMQX Operator 在独立 `emqx` 命名空间管理 EMQX 集群。生产使用持证多节点清单 [`deploy/emqx/cluster.yaml`](deploy/emqx/cluster.yaml)，本地使用社区许可可运行的单节点清单 [`deploy/emqx/cluster.local.yaml`](deploy/emqx/cluster.local.yaml)。本地 Compose 仅转发 MQTT `1883` 和 Dashboard `18083` 到该集群；生产环境应通过 L4 负载均衡和 TLS 暴露 MQTT，Dashboard 保持私网访问。

Docker Desktop 中所有本地 IoT 依赖均归入 Compose 项目 `iot`。原生服务使用原名：`postgres`、`kafka`、`tdengine`、`prometheus`、`grafana`；项目自定义容器采用 `iot-` 前缀，例如 `iot-demo`、`iot-k8s-forward-management-api` 与 `iot-k8s-forward-emqx-listeners`。EMQX 运行在 Kubernetes 的 `emqx` 命名空间。

先确认本机 Docker 依赖已经启动，并且 Kafka 同时给宿主机测试和 k8s Pod 暴露了各自可达的 advertised listener：

```bash
docker rm -f kafka 2>/dev/null || true
docker run -d --name kafka \
  -p 9092:9092 \
  -p 29092:29092 \
  -e KAFKA_CFG_NODE_ID=1 \
  -e KAFKA_CFG_PROCESS_ROLES=broker,controller \
  -e KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_CFG_LISTENERS=HOST://:9092,DOCKER://:29092,CONTROLLER://:9093 \
  -e KAFKA_CFG_ADVERTISED_LISTENERS=HOST://localhost:9092,DOCKER://192.168.65.254:29092 \
  -e KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,HOST:PLAINTEXT,DOCKER:PLAINTEXT \
  -e KAFKA_CFG_INTER_BROKER_LISTENER_NAME=HOST \
  -e KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE=true \
  -e KAFKA_CFG_DELETE_TOPIC_ENABLE=true \
  -e ALLOW_PLAINTEXT_LISTENER=yes \
  bitnamilegacy/kafka:latest

docker inspect kafka --format '{{range .Config.Env}}{{println .}}{{end}}' | grep KAFKA_CFG_ADVERTISED_LISTENERS
# 期望：KAFKA_CFG_ADVERTISED_LISTENERS=HOST://localhost:9092,DOCKER://192.168.65.254:29092
```

宿主机运行 Go E2E 时使用 `localhost:9092`，k8s Pod 访问 Docker Kafka 时使用 `192.168.65.254:29092`。如果 Kafka 只配置单个 advertised listener，客户端会在拿到 broker metadata 后被引导到另一侧不可达的地址，表现为 `iot-core` / `telemetry-ingestor` / `device-worker` Kafka 写入或消费超时。本地 Docker Desktop 默认使用 `192.168.65.254` 作为 k8s 访问 Docker 依赖的网关地址。

先启动本地 EMQX，再安装业务服务：

```bash
kubectl apply -f deploy/emqx/cluster.local.yaml
kubectl wait --for=condition=Ready emqx/emqx -n emqx --timeout=10m
helm upgrade --install iot charts/iot -n iot --create-namespace --wait --timeout 180s
kubectl rollout status deploy/iot-core -n iot
kubectl rollout status deploy/management-api -n iot
kubectl rollout status deploy/telemetry-ingestor -n iot
kubectl rollout status deploy/device-worker -n iot
```

也可以使用仓库脚本一键完成外部依赖连通性检查、Helm 安装和 rollout 验证：

```bash
scripts/helm-deploy-local.sh
```

该脚本会强制 apps-only 部署，默认安装 `management-api`、`iot-core`、`telemetry-ingestor`、`device-worker` 以及它们共享的配置，不会安装 PostgreSQL、Kafka、EMQX、TDengine、Prometheus、Grafana 或 demo。运行前需要按上一步先创建本地 EMQX。
其中 `iot-core` 是 `management-api` 的 gRPC 核心依赖，脚本会等待四个服务全部就绪。
在 Docker Desktop Kubernetes 环境中，脚本会用镜像 ID 生成临时不可变 `iot-app:local-<image-id>` 标签，导入 `desktop-control-plane` 的 containerd 后再传给 Helm，避免固定 tag 重建后被 k8s `IfNotPresent` 复用旧镜像；导入完成即删除本机临时标签。本地镜像只需保留 `iot-app:3.15`。

Helm Chart 定义四个业务服务和可选的 ops-agent。PostgreSQL、Kafka 与 TDengine 通过 Docker Desktop 网关 IP 连接，EMQX 则通过 Kubernetes Service DNS 连接。Docker 容器内访问宿主机端口时仍使用 `host.docker.internal`，例如 Prometheus 通过 `https://host.docker.internal:6443` 访问 Kubernetes apiserver 进行逐 Pod 指标抓取。

给本地 Prometheus 和 demo 建立访问 k8s 业务服务的通道：

```bash
scripts/port-forward-local-monitoring.sh
```

启动全部本地 Docker 依赖、监控和 demo：

```bash
docker compose -f monitoring/docker-compose.yml up -d
```

验证：

```bash
curl http://127.0.0.1:18080/healthz
curl http://127.0.0.1:18084/healthz
curl 'http://127.0.0.1:9090/api/v1/targets?state=active'
docker exec iot-grafana wget -qO- 'http://prometheus:9090/api/v1/query?query=up'
```

## 本地监控

Prometheus 和 Grafana 都用 Docker 本地启动。Prometheus 使用 `kubernetes_sd`（role `pod`）配合专用 ServiceAccount token，经由 apiserver pod proxy（`/api/v1/namespaces/<ns>/pods/<pod>:<port>/proxy/metrics`）抓取 `iot` 命名空间中所有暴露了名为 `metrics` 容器端口的运行中 Pod——每个服务的每个副本都会被单独抓取。Grafana 数据源已经预置为 Compose 内部地址 `http://prometheus:9090`。
现在本地监控会同时覆盖 `management-api / iot-core / telemetry-ingestor / device-worker / demo`，其中 `iot-core` 走独立的 gRPC 指标端口 `9101`。

```bash
helm upgrade --install iot charts/iot -n iot --create-namespace
scripts/port-forward-local-monitoring.sh
docker compose -f monitoring/docker-compose.yml up -d
```

Grafana 默认账号：

- URL: http://localhost:3000
- IoT 目录固定地址：http://localhost:3000/dashboards/f/efobmswzeefi8d/
- Grafana 数据保存在 Docker 命名卷 `iot-grafana-data`，容器使用 `unless-stopped` 自动重启策略；重建容器保留登录配置和数据库，勿删除该数据卷。
- User: `admin`
- Password: `admin`
- 可用 dashboard：`IoT Overview`、`IoT Management API`、`IoT Pipeline`、`IoT Core`

已预置的面板：

- [IoT Overview](http://localhost:3000/d/iot-overview/iot-overview)
- [IoT Management API](http://localhost:3000/d/iot-management-api/iot-management-api)
- [IoT Pipeline](http://localhost:3000/d/iot-pipeline/iot-pipeline)

### Management API 告警可视化

`IoT Management API` 顶部显示关联告警及实例标签；HTTP 请求图表将 5xx 曲线标红，并展示关联规则的触发、恢复时间标记。标记对应告警评估状态变化，不是单次请求的精确时间。

看板顶部提供固定 UID 的规则入口；Alert list 的内置数据源名称为 `-- Grafana --`，与 API 中的规则源标识 `grafana` 不同。

规则模板为 `monitoring/grafana/alerts/management-api-http-5xx.json`：按 `route/status` 计算最近 5 分钟的 HTTP 5xx 平均 QPS，`> 0` 持续 1 分钟触发。没有 5xx 序列时回退到 0；此规则不负责检测服务离线。5 分钟窗口也意味着最后一次错误后不会立刻恢复。

该模板通过 Grafana API 导入，不做只读文件 provisioning，导入后仍可在页面调整阈值、暂停和通知渠道。新环境先创建名为“钉钉”的联系人（或修改模板中的 receiver）；Webhook 凭证只保存在 Grafana，不进入仓库。首次导入示例：

```bash
curl --fail-with-body -u "admin:${GRAFANA_ADMIN_PASSWORD}" \
  -H 'Content-Type: application/json' -H 'X-Disable-Provenance: true' \
  --data-binary @monitoring/grafana/alerts/management-api-http-5xx.json \
  http://localhost:3000/api/v1/provisioning/alert-rules
```

已有规则更新时改用 `PUT /api/v1/provisioning/alert-rules/iot-management-api-http-5xx`。模板不会自动覆盖在 Grafana 页面中做的修改。暂停中的规则不会产生新的触发标记；历史标记从关联面板之后开始记录，不会补写之前的事件。

另有 `monitoring/grafana/alerts/management-api-healthz-qps.json`：只检测 `/healthz`、`2xx` 序列，与图表一样使用 5 分钟平均 QPS，严格 `> 1 req/s` 在下次评估时触发（`for: 0s`，通知 `group_wait: 0s`）。本地 `Management API HTTP` 分组每 60 秒评估一次；通知使用已有“钉钉”联系人。该曲线显示橙色虚线阈值，规则关联同一 HTTP 面板，且不会改变 5xx 规则。首次导入沿用上面的 POST 命令、更换文件名；更新使用 UID `iot-management-api-healthz-qps`。

另有两条规则针对死信链路而非单个服务。`monitoring/grafana/alerts/dlq-writes.json`（UID `iot-dlq-writes`，warning，`for: 1m`）在 `sum by (job, stage) (rate(iot_dlq_publish_total{result="ok"}[5m]))` 大于 0 时触发，表示正在产生死信；`monitoring/grafana/alerts/dlq-write-failures.json`（UID `iot-dlq-write-failures`，critical，`for: 0s`）在同样表达式取 `result="error"` 时触发，表示消息既没进正常链路也没进 DLQ：消费者会一直阻塞在该 offset，`device-worker` 重试后退出并重启（见 `docs/adr/0004`）。两条规则同属 `IoT DLQ` 分组、使用同一联系人，并都只关联 `iot-pipeline` 看板、不带 panel id——该看板目前没有死信面板，链接只打开看板而不是触发序列的图表。指标对每个 stage 都预置了序列，因此表达式在第一条死信出现前即可评估。死信可重放时长由 `KAFKA_DLQ_RETENTION_MS` 决定（默认 7 天），仅在本发布创建 `iot.dlq` 时生效。导入沿用同一 POST 命令、更换文件名。

### 死信重放运行手册

`iot.dlq` 故意没有消费者：只有根因修好之后重放才是正确的，重放的命令会让设备再次动作，而在故障期间把积压自动推回链路只会放大故障。见 `docs/adr/0006`。任一条 DLQ 告警触发时：

1. 确定 stage 与失败原因。告警描述里带有 stage；查看记录先跑 dry-run，它不重发也不移动 consumer group：
   `kubectl exec -n iot deploy/device-worker -- /usr/local/bin/dlq-replay -brokers <bootstrap>:9092 -stage <stage> -dry-run`
2. 先修根因。重放进仍然损坏的链路会再次回到 DLQ，而重放命令会让设备重复动作。
3. 重放该 stage：
   `kubectl exec -n iot deploy/device-worker -- /usr/local/bin/dlq-replay -brokers <bootstrap>:9092 -stage <stage> -limit 100`
4. 再跑一次 dry-run 确认该 stage 已排空。工具会输出 `scanned/replayed/skipped`，并在 topic 静默 `-idle-timeout`（默认 5s）后正常退出。

每个 stage 有独立 consumer group（`iot-dlq-replay-<stage>`），因此定向重放不会漏掉其他 stage 的记录；需要刻意全量重扫时用 `-group` 覆盖。记录只在 `KAFKA_DLQ_RETENTION_MS`（默认 7 天）窗口内可重放：修得比这更晚就会永久丢失，而告警是唯一的提醒。K8s 探针自身流量约为 0.3 req/s/副本（readiness periodSeconds=5 加 liveness periodSeconds=10），healthz QPS 阈值已设在探针基线之上，不会由探针流量触发；需要演示触发时可循环请求 /healthz 产生额外流量。

### 钉钉通知模板

`monitoring/grafana/notifications/dingtalk.tmpl` 定义 `iot.dingtalk.title`、`iot.dingtalk.message` 和 `iot.dingtalk.payload`，本地保存于 Grafana 的 `iot.dingtalk` 模板组。联系人引用见 `dingtalk-contact.json`；这是不含 URL 的配置片段，不可直接覆盖完整联系人。

- 标题包含固定 `grafana` 关键词、触发/恢复状态、规则名称和数量。
- 联系人名称仍为“钉钉”，集成类型使用 Webhook，通过 Custom Payload 直接向原机器人 URL POST 钉钉 Markdown JSON；不使用原生 DingDing 的整体跳转 ActionCard（其 singleURL 固定跳到告警列表）。无需转发服务。
- 正文按实例展示级别、服务、路由、HTTP 状态、摘要、详情，以及 UTC+8 开始/恢复时间；无值的可选字段不展示。JSON 由 `data.ToJSON` 编码，不手动拼接文案，以正确处理引号和换行。
- 按规则提供的 URL 展示图表、看板、规则、处理手册和临时静默链接，单条消息最多展示 10 个实例。链接继承 Grafana 对外地址，目前为 localhost，其他设备访问需另行配置可达地址。
- `disableResolveMessage: false` 开启恢复通知；此次模板规范化不改变规则阈值、评估周期、分组或重复通知频率。
- 部署顺序：先通过 `PUT /api/v1/provisioning/templates/iot.dingtalk` 保存模板（`X-Disable-Provenance: true` 保留 UI 编辑能力），再应用联系人片段。Webhook URL 是受保护配置，需限制联系人读取权限；不要打印、导出到仓库或提交机器人 token。
- 修改模板优先在通知模板组中进行。已打开的联系人编辑页必须刷新后再保存，避免旧表单覆盖模板引用。

设置 `GRAFANA_ADMIN_PASSWORD` 后运行 `python3 scripts/test-grafana-notification-template.py -v`，通过本地 Grafana 模板预览 API 验证触发、恢复、缺失字段、多实例截断、Markdown JSON 和四个独立链接；不会向钉钉发消息。可用 `GRAFANA_URL`、`GRAFANA_USER` 指定其他测试实例。钉钉历史卡片不会随模板更新，应在新消息上验证；联系人测试通知可能缺少规则 GeneratorURL，因此不展示“查看规则”，真实规则通知才包含该链接。

## Helm 部署

仓库里已经提供 Helm Chart：[`charts/iot`](charts/iot)

```bash
helm upgrade --install iot charts/iot -n iot --create-namespace --wait --timeout 180s
```

本地一键脚本：

```bash
scripts/helm-deploy-local.sh
```

脚本默认只部署应用本身：

- `management-api`
- `iot-core`
- `telemetry-ingestor`
- `device-worker`

脚本默认会先从 k8s Pod 内检查外部 PostgreSQL、Kafka、EMQX、TDengine 端口是否可达。若目标环境使用云服务或 CI 不需要这个检查，可以关闭：

```bash
CHECK_EXTERNAL_DEPS=0 scripts/helm-deploy-local.sh
```

当前 Helm 部署固定只包含应用本身和共享配置。PostgreSQL、Kafka、TDengine、Prometheus、Grafana、demo 都由独立平台或本地 Docker Compose 管理；EMQX 由独立的 Operator Release 管理，均不进入业务 Helm release，也没有可重新启用的内置依赖模板。

### iot-core gRPC mTLS

`iot-core` 的 gRPC 端口（9001）支持双向 TLS：启用后服务端强制校验客户端证书，只有持 `management-api` 客户端证书的调用方才能建立连接，不再仅依赖 NetworkPolicy 做命名空间隔离。

- 由环境变量驱动：`IOT_CORE_TLS_CERT` / `IOT_CORE_TLS_KEY` / `IOT_CORE_TLS_CA`（服务端与客户端相同），客户端另可用 `IOT_CORE_TLS_SERVER_NAME` 覆盖校验名。三个变量全部未设置时保持明文（本地裸跑兼容），只设置部分时进程启动直接报错。
- Helm 通过 `grpcTLS.enabled=true` 开启，Secret（默认 `iot-grpc-tls`）需包含 `ca.crt`、`server.crt`、`server.key`、`client.crt`、`client.key`，挂载到两个 Deployment 的 `/etc/iot/grpc-tls`。
- 本地脚本 `scripts/helm-deploy-local.sh` 默认启用 mTLS：自动调用 `scripts/gen-grpc-certs.sh` 生成本地自签 CA 与服务端/客户端证书（输出到 `deploy/grpc-certs/`，已 gitignore）并创建 Secret。可用 `GRPC_TLS_ENABLED=0` 关闭。
- 生产环境应使用真实 CA 或 cert-manager 签发证书，并注意轮换证书后需要重启 Pod 生效。

### 可靠性补偿与租户访问

`MANAGEMENT_API_TOKEN` 是跨租户管理 Token；可通过 Secret 中的 `MANAGEMENT_API_TOKENS` JSON 对象（例如 `{"token-a":"tenant-a"}`）增加租户 Token。租户 Token 可列出本租户设备，并访问对应设备、命令及遥测接口；不能管理全局租户。所有业务接口均按路径中的 tenantId 鉴权。本地部署脚本接受 `IOT_MANAGEMENT_API_TOKENS`。

worker 每 30 秒按 ID 游标扫描最多 500 条、接收时间超过两分钟的未完成遥测，补写 TDengine 并更新标记。租户过滤在 LIMIT 前完成。`command.ack` 死信重放需要 `POSTGRES_DSN`，直接补写 ACK；`mqtt.kafka` 重放转换为 Kafka 遥测记录，非法 MQTT 消息不可直接重放。已 sent 或进入终态的命令重放跳过 MQTT 下发，设备仍需按 commandId 去重，详细语义见 ADR 0007。

`/healthz` 用于存活检查；`/readyz` 检查 PostgreSQL，management-api 则检查 gRPC 到核心及 PostgreSQL 的完整路径。ingestor 和 worker 还必须有已连接的 MQTT 且所有所需订阅实际获准 QoS 1；未订阅、部分订阅、拒绝、断线、重连待确认和停机时不就绪，重连后重新确认全部订阅。四个服务均配置 PDB。Kafka 分区数可通过 `kafka.topicPartitions` 设置，只对新 topic 生效；现存 topic 扩分区须人工执行。

本地监控首次启动前执行 `scripts/port-forward-local-monitoring.sh`，生成专用只读 token 和 CA 文件。Prometheus 通过 kind 网络访问 apiserver，校验证书并逐 Pod 抓取，保留原有 job 标签以兼容看板。CA 轮换后需重新运行脚本并重建 Prometheus 容器。


## 请求幂等、遥测持久化与数据库迁移

创建命令时可携带 `Idempotency-Key` 请求头（1–128 个不含空格的可打印 ASCII 字符）。同租户、同 key、同设备和相同 JSON 载荷返回原命令（HTTP 201），不会重复创建命令或审计事件；更换设备或载荷返回 409。key 在对应命令记录存在期间保留。不传 key 保持原有行为，客户端重试时应复用同一个 key。

`telemetry-ingestor` 关闭 MQTT 自动 ACK，优先将遥测写入 PostgreSQL 收件记录后确认；Kafka 发布失败或进程随后退出时，worker 会补偿未完成的 TDengine 写入。PostgreSQL 不可用时，Kafka 或 DLQ 成功写入也可完成确认；所有存储失败则不确认并退出。停机先停止接收新任务，排空在途发布。此保证覆盖应用已接收的消息，设备离线和 broker 未投递消息仍需单独配置 EMQX 会话策略。

迁移工具内嵌 `migrations/001_init.sql`，在空的 PostgreSQL 数据库中创建当前版本所需的表、约束和索引。初始化在同一事务中执行，通过 advisory lock 串行化并发调用，可在当前结构上重复运行。部署前用迁移角色执行下面的命令。

```bash
# POSTGRES_DSN 由部署环境注入，不将凭据写入命令或仓库。
go run ./cmd/migrate
```

随后应用设置 `POSTGRES_AUTO_MIGRATE=false`，使用仅有业务读写权限的数据库角色；本地默认 true。镜像包含 `/usr/local/bin/migrate`。生产配置示例见 `charts/iot/values-production.yaml`：启用 mTLS、HPA、节点/可用区分散及 Kafka RF=3、ISR=2、6 分区。部署前替换域名、镜像和 Secret，并安装 metrics-server；扩容现存 Kafka topic 仍需人工操作。该示例不创建外部高可用依赖，HPA 参数需要压测调优。

CI 包含隔离 PostgreSQL 回归、REST→gRPC→数据库幂等验证、vet、race、Helm 双配置校验和 protobuf 漂移检查。 Kafka bootstrap 矩阵覆盖 `localhost:9092` 和 `127.0.0.1:9092`，broker 始终公布 `localhost`，同时验证两种地址缓存的元数据就绪。本地设置独立测试数据库 `IOT_POSTGRES_TEST_DSN` 后运行 `go test ./...`；每个数据库测试创建并清理独立 schema。详见 ADR 0008。

遥测 `payload` 必填且必须为 JSON 对象（允许空对象）。MQTT、REST 和 gRPC 摄入拒绝缺失、null、数组或标量；gRPC 返回 `InvalidArgument`，REST 返回 HTTP 400。遥测订阅必须实际获准 QoS 1；SUBACK 缺失、拒绝或降级会使 ingestor 报错退出，重连时同样检查。

运行期 PostgreSQL 操作透传调用方取消信号，并设默认 5 秒上限；结构迁移保留独立维护预算。命令过期和恢复扫描每种状态转换最多处理 500 条，以 `FOR UPDATE SKIP LOCKED` 跳过已锁命令，让其他命令继续派发。状态和审计保持原子提交，被跳过的行由后续扫描处理。

DLQ writer 的 batch 上限为 2 MiB，为现有约 1 MiB 业务消息预留 Base64 和元数据空间。启动时将 DLQ `max.message.bytes` 提升到至少 2 MiB，保留更大的运维配置；其他 topic 不变。重放 reader 上限为 10 MB。`valueBase64` 保留完整原文字节，不截断；包装后仍超限时继续报错且不确认。

遥测接入时记录服务端接收时间。消费和重放 Kafka 遥测时必须有 `TelemetryRecord.receivedAt`，缺失时 worker 将原消息写入 `telemetry.decode` 死信。对于 `mqtt.kafka` 阶段的原始 MQTT 信封，重放使用死信中必填的服务端时间 `occurredAt`。只有接收时间递增时才一起更新设备的 `last_seen_at` 和 `last_msg_id`。

## 开发建议

- `tenantId` 必须贯穿所有写入和查询路径
- Kafka 消费端必须按幂等设计
- TDengine 负责时序数据，PostgreSQL 负责业务元数据和状态
- 命令状态机建议保持 `created -> published -> sent -> acked / timeout / failed`
- 保持逻辑多租户隔离，避免过早引入复杂分库分表
- Demo 模拟器当前作为外部造流服务运行，不进入业务 Helm release

## 贡献

欢迎提交 Issue 和 Pull Request。开始前请阅读 [CONTRIBUTING.md](CONTRIBUTING.md) 和 [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)。

建议在提交前先运行：

```bash
go test ./...
```

安全问题请参考 [SECURITY.md](SECURITY.md)，不要在公开 Issue 中披露漏洞细节。

## 许可证

本项目使用 [Apache License 2.0](LICENSE)。

TDengine 初始化和单次写入由 `TDENGINE_WRITE_TIMEOUT` 限时（默认 `5s`，
Helm 为 `tdengine.writeTimeout`），消费/补偿任务取消会中断在途 HTTP 请求，未完成记录保留待补偿标记。
Kafka topic 初始化同时约束连接读写、主动取消及总计 60 秒的重试/退避预算。
worker 仅在所有 ACK topic 均获准 QoS 1 后启动业务处理；拒绝、降级或超时会使 worker 报错退出，重连订阅失败同样处理。
分页接口的非法游标、错误 URL 查询编码或非法页大小返回 HTTP 400，存储故障仍返回服务端错误。


运行镜像包含公共 CA 根证书，供 HTTPS 客户端使用。本地部署新增 Python 3 前置要求，
通过 JSON 编码器构造 EMQX 回调请求头，保持 token 字节不变。设备 secret 限制为
1–72 个 UTF-8 字节；指令及遥测 JSON 拒绝 NUL、未配对 UTF-16 surrogate 和超出
JSONB 存储范围的数字，这些输入返回 HTTP 400。分页必须完整解析为整数，正文只能
包含一个 JSON 文档。

指令受理检查完整编码消息及 PostgreSQL JSONB 规范化结果，在 1 MiB Kafka 预算中
预留 1024 字节传输开销。topic 初始化失败或分区/副本数不匹配会阻止启动，所有
生产者关闭自动建 topic；升级修改这些配置前，需要先由运维调整现有 topic。
TDengine 以整数毫秒写入时间戳，写入结果与连接时区无关。


设备凭据禁止使用 worker、ingestor、demo 的保留 MQTT ClientID（基础名称及其带短横线
后缀的形式）。

JSONB 校验在构造大十进制字符串前，用字节预算保守估算数字及文本展开成本。遥测
payload预算为1MiB减4096字节，其他JSONB输入限制为1MiB；新建租户name为1–256 UTF-8字节且非空白，productId为1–64字符ASCII标识；遥测
写库前再次检查PG规范化结果。超预算返回HTTP400，已有超大历史行不自动改写。
租户、设备、命令和遥测列表同时受条数及2MiB响应预算约束，游标指向最后实际返回
的记录，因此单页可能少于pageSize。gRPC默认4MiB接收上限不变；单条历史记录仍
超过预算时返回明确的前置条件错误，需要运维修复。

Kafka初始化会在共享deadline内尝试其他bootstrap地址；超时/恢复扫描独立于命令
发布循环。网关显式启用gRPC客户端tracing，健康探针继续保持未采样。

TDengine 数据库必须使用 `ms` 精度。启动时检查已有数据库，遇到 `us`/`ns`
在消费前明确拒绝；应配置独立的毫秒库，不会自动改写旧数据单位。后台补偿会跳过
结构化时间范围拒绝，同时在 PostgreSQL 保留原文和未完成标记供修复及后续扫描，
避免保留范围外记录阻塞后面的健康数据。HTTP trace 对 401/404 同样仅记录方法、
路由模板和状态，所有 exporter 都不采集原始查询、路径标识和请求头。
