# IoT 平台生产部署指南

[English](production-deployment.md) | 简体中文

## 目标架构

生产环境按职责拆分部署，不将所有组件放进同一个业务 Helm Release：

- `iot` 命名空间：四个无状态业务服务，以及可选的只读 ops-agent。
- `emqx` 命名空间：设备 MQTT 长连接集群。
- `observability` 命名空间：Prometheus、Grafana、用于命令追踪的 Tempo，以及按需启用的 Alertmanager。
- 数据与消息平台：PostgreSQL、Kafka、TDengine 由独立平台团队管理，或采用各自的 Operator 管理，不能与业务服务生命周期绑定。

`charts/iot` 部署 `iot` 命名空间中的四个业务服务，并可按需启用 ops-agent。集群控制面的 etcd 由 Kubernetes 平台管理；本项目不再部署业务 etcd。`management-api` 通过无头服务 `iot-core-grpc` 发现已就绪的 Core Pod，按 RPC 轮询。

管理网关提供浏览器控制台和业务 REST API。业务、控制台和平台告警队列使用同一个 PostgreSQL 数据库，分别通过 `POSTGRES_DSN`、`CONSOLE_DB_DSN`、`OPS_ALERT_DSN` 使用独立运行账号。[系统架构图](images/architecture.zh-CN.svg) · [控制台配置与截图](console.md)

固件发布方将版本化的二进制文件上传到只允许新增版本的制品仓库。S3 固件桶和遥测归档桶独立备份；IoT 业务库保存签名清单与批次。给现场终端提供可达且受信任的 HTTPS 地址并保留 Range。仓库管理、制品发布凭据和签名私钥分别授权。本地下载入口只绑定环回，适用于模拟终端。生产要求逐台授权时需接入设备身份鉴权，并在真实车载或储能终端上验证安装条件、自检和回滚。[固件发布与接入](ota.md) · [Amazon S3 中国区配置](ota.md#amazon-s3-中国区)

## 生产与本地映射

本地不是生产替代品，但按部署边界模拟生产：需要购买或托管的能力以 Docker 单实例模拟，需要自建 Kubernetes 的能力实际部署到本地 Kubernetes。这样可以提前验证网络、服务发现、凭证注入和发布边界，而不伪造高可用或跨可用区能力。

| 能力 | 生产推荐 | 本地对应方式 |
| --- | --- | --- |
| Kubernetes 控制面 | 托管 Kubernetes；平台负责控制面 etcd | Docker Desktop Kubernetes；不部署业务 etcd |
| 业务服务 | Kubernetes 的 `iot` 命名空间 | 同样部署到本地 Kubernetes 的 `iot` 命名空间 |
| EMQX 长连接 | Kubernetes 的 `emqx` 命名空间，EMQX Operator 管理集群 | 同一 Operator、命名空间、PVC 与 Service DNS；受社区许可限制为单 Core 节点 |
| PostgreSQL、Kafka、TDengine | 优先托管数据/消息/时序服务 | Docker Compose 容器模拟私网托管端点 |
| 固件仓库 | CI 上传到版本化仓库，设备从 HTTPS 分发入口下载 | 可选 OTA Compose 配置，SeaweedFS 与持久卷 |
| 跨集群注册与配置 | 托管注册配置中心，按需启用 | 当前单集群不启用注册中心；跨集群方案确定后再接入 |
| 指标、看板与告警 | 优先托管可观测服务 | Docker Compose 的 Prometheus 与 Grafana；配置通过 Git/Provisioning 管理 |
| API 与 MQTT 对外入口 | 托管 L4/L7 负载均衡、网关和 TLS | 管理 API 经 Compose 转发到宿主机 18080；Docker Desktop 通过 EMQX LoadBalancer 暴露 MQTT 1883 |

## 跨集群原则

- 集群内同步调用一律使用 Kubernetes Service DNS；不引入业务 etcd 或注册中心。
- 跨集群流量先经私网连通、全局流量调度和网关，再按需使用托管注册配置中心发现动态后端。
- 注册中心保存的是服务实例和配置，不承担设备 MQTT 长连接；设备始终通过 L4 负载均衡访问 EMQX。
- 多地域优先采用每地域独立 Kubernetes 与本地服务发现，避免把全部业务调用集中依赖一个跨地域注册中心。

## 服务清单与推荐方式

| 服务 | 职责 | 推荐部署位置 | 推荐方式 |
| --- | --- | --- | --- |
| API Gateway / Ingress | TLS 终止、认证、限流和对外 API 入口 | 平台网关命名空间 | 由平台统一部署高可用 Gateway 或 Ingress Controller；仅将 `management-api` 暴露为 HTTP API。当前 Chart 不安装网关。 |
| `ops-agent` | 租户命令诊断、Grafana 告警分析和报告投递 | `iot`，按需启用 | 独立 Deployment/ClusterIP、专用 Secret；可连接外部模型。 |
| Tempo | 采样链路导入与查询 | 可观测平台 | OTLP 写入、HTTP 查询；按容量设计保留期。 |
| `management-api` | REST API、鉴权边界、调用核心服务 | `iot` | Kubernetes Deployment；生产至少 2 副本、HPA、PDB、滚动更新和拓扑分散。通过 `dns:///iot-core-grpc:9001` 调用核心服务。 |
| `iot-core` | 租户、设备、命令、状态等核心 gRPC 业务 | `iot` | Kubernetes Deployment；生产至少 2 副本、HPA、PDB、滚动更新和拓扑分散。无头服务提供 gRPC 地址，原有 `iot-core` ClusterIP 保留鉴权、指标和 gRPC 端口。 |
| `telemetry-ingestor` | 校验 MQTT 遥测，写入 PostgreSQL 收件记录并向 Kafka 发布事件 | `iot` | Kubernetes Deployment。通过 EMQX 共享订阅扩容，并为每个 Pod 注入唯一 MQTT Client ID；当前 Chart 默认 2 副本，已具备这两项配置。Chart 已有 PDB、可选 HPA 和拓扑分散，生产应通过 overlay 启用并压测调优。 |
| `device-worker` | Kafka 消费、状态/时序落库、命令投递、ACK 更新 | `iot` | Kubernetes Deployment。通过 Kafka 分区和消费者组扩容；ACK MQTT 订阅使用共享订阅且 Client ID 由 Pod 名唯一化。当前 Chart 默认 2 副本；Worker 投递前在 PostgreSQL 校验设备下行权限并原子领取投递租约。租约过期后可能再次投递，设备须按命令 ID 去重。进一步扩容前仍需增加 Kafka 分区（`kafka.topicPartitions`，仅在 topic 创建时生效）。 |
| EMQX | MQTT 接入、会话、订阅和设备长连接 | `emqx` | 独立 EMQX 集群，由 EMQX Operator 管理；至少多节点、反亲和、PDB、滚动升级和 TCP 负载均衡。设备长连接通过 L4 负载均衡进入 EMQX，而不是进入业务 Pod。EMQX 5.9+ 的集群必须配置许可证 Secret。仓库清单见 [`deploy/emqx/cluster.yaml`](../deploy/emqx/cluster.yaml)。 |
| PostgreSQL | 业务状态、在线遥测原文、去重回执、分钟计数、设备告警及 Webhook 发件记录 | 独立数据平台 | 优先使用托管高可用 PostgreSQL；自建时使用受支持的 PostgreSQL Operator，配置主备、备份、PITR、监控和定期恢复演练。 |
| Kafka | 遥测、命令等异步事件流 | 独立消息平台 | 优先使用托管 Kafka；自建时使用 Kafka Operator，至少 3 broker、跨故障域、副本因子、幂等生产和消费者 lag 监控。业务消费者必须保持幂等。 |
| TDengine | 按设备写入数值测点和消息摘要 | 独立时序数据平台 | 采用托管服务或独立 TDengine 集群；自建时使用受支持的 Operator/Helm、持久卷、备份、版本固定和恢复演练。不能与 `device-worker` 部署在同一生命周期中。 |
| Prometheus | 指标抓取、规则评估和短期指标存储 | 托管可观测平台优先 | 优先托管指标服务；需要私有化时在 `observability` 命名空间使用 Prometheus Operator，配置 ServiceMonitor/PodMonitor、持久卷、告警规则与容量保留策略。 |
| Grafana | 看板、告警规则、联系人和通知策略 | 托管可观测平台优先 | 优先托管看板与告警服务；需要私有化时独立于业务 Release 部署，使用 Provisioning/Git 管理数据源、看板和告警模板。高可用时使用外部共享数据库，不能依赖容器内 SQLite。 |
| Alertmanager | Prometheus 告警去重、分组、静默和路由 | `observability`，按需 | 当告警规则由 Prometheus 统一评估时部署为高可用集群，并按团队、值班和升级策略路由。当前项目告警由 Grafana Alerting 管理，不应对同一规则同时使用两套通知链路。 |
| `demo` | 本地造流、联调和压测 | 不进入生产 | 仅在开发、预发或独立压测环境运行，使用独立租户和限流，禁止接入生产 MQTT、Kafka 或数据库。 |

## 服务发现与连接原则

- Helm 将 `IOT_CORE_ENDPOINTS` 设为 `dns:///iot-core-grpc:9001`。网关每 30 秒请求刷新 DNS，通过 `round_robin` 在已连接的就绪副本间轮询。扩缩容和就绪状态变化需要等待 DNS 缓存和连接状态更新。mTLS 仍校验证书名称 `iot-core`。
- Core 启动与存活探针检查 gRPC 端口 9001。就绪探针访问 9101 上的 `/readyz`，PostgreSQL 在 2 秒内未响应或连接失败时返回 503。Kafka 或 TDengine 故障期间仍可提供设备认证和查询，需另查积压与写入指标。
- 排查请求分布时，用 `kubectl -n iot get endpointslices -l kubernetes.io/service-name=iot-core-grpc -o wide` 核对 Pod 地址，再比较各副本的 gRPC 请求量。轮询按请求次数分配，耗时较长的调用仍可能造成 CPU 使用率差异。
- PostgreSQL、Kafka、TDengine、EMQX 均通过稳定的内部域名或私有网络入口连接；连接凭证使用 Secret 管理，禁止写入镜像、Chart 默认值或仓库。

## 生产上线基线

1. 业务服务配置 readiness/liveness/startup probe、资源 request/limit、PDB、HPA 和跨节点/可用区拓扑分散。
2. 所有镜像使用不可变版本或摘要，禁止生产使用 `latest`；发布经 CI 构建、镜像扫描和 Helm 渲染校验后执行。
3. EMQX、PostgreSQL、Kafka、TDengine 分别建立容量、可用性、延迟、错误率和备份恢复监控；设备 TCP 长连接的扩容、驱逐和升级要结合连接迁移策略演练。
4. Prometheus 负责指标采集，Grafana 负责看板与当前告警链路；通知渠道按团队、值班与升级策略配置，并定期测试触发和恢复消息。
5. 定期执行 PostgreSQL、TDengine 与 Grafana 数据恢复演练；Kafka 按保留策略和消费者 offset 设计重放方案。

## 安全、可靠性与数据模型基线

- MQTT 认证统一回调 `iot-core` 内部认证端点，设备用户名为 `tenantId:deviceId`，设备密钥在注册或轮换时提供，数据库保存 bcrypt 哈希；EMQX `authorization.no_match=deny`，由认证响应下发精确租户/设备 ACL。生产环境应再通过 NetworkPolicy、服务身份认证和 TLS 保护回调端点。
- 健康探针 `/healthz`、`/readyz` 和 MQTT Schema 可公开访问。`/api/v1/tenants` 下的管理接口使用运行时 Secret 提供的 Bearer 令牌。人员在 `/console/` 登录，边缘采集器使用设备凭据访问 `/device-api/`。可选配置 `MANAGEMENT_API_TOKENS` 将令牌绑定到指定租户，单个租户令牌泄露时无法访问其他租户数据。
- 普通命令的 `ttlSeconds` 默认 300 秒。派发和 MQTT 投递均检查 `expiresAt`。超过下发期限后不再发起新尝试。看板按原因统计 `iot_command_timeouts_total`，`delivery_unknown` 先查 MQTT 发布确认，`ack_deadline_elapsed` 先查设备回执。命令有效期、租约、回执期限和设备在线状态均按 PostgreSQL 时间判断。
- MQTT 接入服务在等待设备锁前读取设备启用版本，重试时保留原版本。设备重新启用前的积压样本，以及未能取得数据库快照的恢复样本，只写入历史。若历史曲线有数据但设备仍显示离线，先核对重新启用后是否收到新的实时样本。
- 命令创建先写 PostgreSQL `created` 状态；`iot-core` 多副本通过 `FOR UPDATE SKIP LOCKED` 领取租约，发布到 Kafka 成功后变为 `published`，Worker 收到 Broker 的 QoS 1 PUBACK 后记录 `sent` 和设备回执截止时间，达到 deadline 未 ACK 变为 `timeout`，ACK 写入 `command_ack` 和 `command_events`。命令 ID 使用 UUIDv7，便于排序和跨副本唯一。首次回执必须已有投递尝试。设备快速返回结果时，回执可能先于 `sent` 落库。
- 每个启用命令消费的 Worker 使用两条 MQTT 连接。原客户端订阅设备 ACK 和影子请求，另一个客户端在原 ID 后追加 `-downlink`，只发布命令。为每个副本预留两个唯一 ID 和相应连接额度。下行连接断开或等不到 PUBACK 时，Worker 废弃这条连接并重新建连，保留订阅。命令投递结果仍未知，按命令 ID 检查设备回执和投递租约，避免手动重复下发。
- Kafka 尚未就绪时，Core 仍可提供设备鉴权和基于 PostgreSQL 的接口。新命令在有效期内等待派发，REST 遥测已收件但发布失败时返回可重试的服务错误。
- PostgreSQL 和 EMQX 可用时，Kafka 中断期间接入服务仍将有效 MQTT 遥测写入收件表，Worker 根据收件记录补写 TDengine。此时重启 Worker 也能接收已发命令的设备回执。Kafka 启动期间若 PostgreSQL 写入超时，接入服务会重试未确认的遥测。Kafka 恢复后仅派发仍在有效期内的命令。接入服务将格式错误或设备标识不匹配的 MQTT 消息写入 PostgreSQL 后确认收件。Kafka 恢复后，任一接入副本都可接手并投递到 `iot.dlq`，投递语义为至少一次。
- TDengine 尚未就绪时，Worker 可下发命令、处理回执、检查离线告警和投递 Webhook。已收件遥测在 PostgreSQL 中等待补写，时序表结构验证通过后恢复写入。EMQX 不可用期间重启 Worker，离线设备扫描和通知入队仍会运行。只要 PostgreSQL 和 TDengine 可用，已收件遥测也能完成时序补写。Kafka 可用时，遥测消费和积压监控会独立启动。Worker 领取命令投递租约前和发布命令前，都要确认发布连接和设备回执订阅已就绪。
- 接入服务在最多 15 毫秒内合并最多 16 条来自不同设备的小型实时遥测，共用一次 PostgreSQL 提交。补传、超过 64 KiB 的载荷及已带收件时间的重试直接逐条处理。遇到生效的告警规则、重复消息或锁冲突时，回滚整批再分别处理。查看 `iot_pipeline_duration_seconds_count` 的 `mqtt_batch_commit` 和 `mqtt_batch_fallback` 阶段可比较批次提交和回退次数。
- 每个 Worker 的实时遥测并发上限由 Helm `deviceWorker.telemetryConcurrency` 或环境变量 `DEVICE_WORKER_TELEMETRY_CONCURRENCY` 设置，范围 1～64，默认 6。实际并发最多为连接池上限减 3，至少 1。命令、回执和后台补偿仍共享连接池，小连接池无法保证各任务独占连接。
- Worker 按分区顺序处理遥测，每批最多 16 条。未满批次每 20 毫秒进入调度，满批直接进入调度。已处理的 Kafka 位点每 50 毫秒合并提交。命令逐条同步提交位点。命令位点提交遇到暂时故障，或处理消息时 Kafka 协调器发生切换，Worker 会停止受影响消费组的分区处理并从已提交位点重新入组。另一组消费者、设备回执和后台补偿可继续工作。结合 `iot_device_worker_total{kind="command",result="commit_error"}` 和消费组积压判断恢复情况。重新消费的命令仍要通过数据库投递次数和租约检查。位点提交前若进程退出，已完成的遥测可能被再次消费。排查时按租户、设备和消息 ID 核对收件记录，重复的死信按来源主题、分区和位点识别。
- 需要重放的解码、存储和投递错误记录会写入 `iot.dlq`，成功后才提交原消费位点。先按[死信重放](local-development.zh-CN.md#死信重放)核对记录，再执行 `dlq-replay -stage <stage> -limit N -confirm <token>`。工具会输出永久不可重放记录的死信分区、位点和原因，并推进重放消费组。`command.topic`、`command.encode` 和 `command.mqtt` 发生在投递准入后，原派发序号已用完，仅供诊断。重放工具会跳过这些记录，符合条件的重试由调度器重新派发。找不到命令、尚无投递尝试或与已存结果冲突的 ACK 会被跳过，已有结果保留。暂时性存储或发布故障会保留位点，`-dry-run` 保留所有位点。
- 租户和命令列表使用 keyset cursor 分页，单页上限 100；禁止在 REST 层一次性拉取全表。
- Worker 把消息摘要写入 `telemetry`，把绑定物模型中通过校验的数值测点写入 `telemetry_points`。每个租户、设备和测点使用单独子表，时间戳和消息 ID 构成复合键。摘要按 PostgreSQL 的 `payload::text` 字节计算。Core 使用只读的 `TDENGINE_READ_DSN` 查询曲线、CSV、预测和车辆日报。确认 TDengine 的 KEEP、备份和可恢复范围覆盖业务查询期。
- 当前源码和构建基线为 `go.mod` 指定的 Go `1.27.5`；生产镜像构建应在 CI 中安装同一工具链并锁定依赖校验和。

## 当前 Chart 与生产差异

当前 `charts/iot` 是本地可运行的 applications-only Chart，默认将 `management-api`、`iot-core`、`telemetry-ingestor`、`device-worker` 四个服务各部署 2 副本，且每个服务均带 PDB（`minAvailable: 1`），并连接外部依赖。外部 Ingress 或 L7 网关、EMQX、PostgreSQL、Kafka、TDengine、Prometheus、Grafana、Alertmanager 和 demo 均单独部署。

投入生产前，应按本指南分别建设这些平台服务，并启用生产 overlay 的 HPA/拓扑分散，配置 TLS/Secret、容量基线与灾备演练（Chart 已为四个业务服务内置 PDB）；`device-worker` 扩容前还必须完成 Kafka 分区规划（`kafka.topicPartitions`）。

## 已实现的可靠性与监控基线

启用平台告警分析后，每个 Agent 最多并行处理两项任务，每项总预算 65 秒，取证和模型分析最多使用 45 秒。通过内网抓取 Agent 的 `/metrics`。`iot_ops_alert_ready_age_seconds` 表示最早可领取任务已等待的秒数，排除在途租约和退避中的任务。

可选的 ops-agent 使用 `/healthz` 检查存活。启用告警分析后，若 `/readyz` 返回 503，请检查 Agent 运行账号能否连接 PostgreSQL、读取队列表，以及表结构是否符合[初始化脚本](../db/init.sql)。仅启用命令诊断时可以独立运行。

四个业务 Deployment 均已有 PDB。management-api readiness 验证核心 gRPC 与 PostgreSQL，ingestor/worker readiness 验证 PostgreSQL 和 MQTT 订阅就绪状态；存活检查独立。本地 Prometheus 使用命名空间级 Role 经 apiserver proxy 抓取每个 Pod，并校验 CA、保留服务 job 标签；生产由可观测平台直接抓取 Pod。

可选租户 Token 使用 Secret 中的 JSON token→tenant 映射，列出租户需要全局管理 Token。Kafka 新 topic 的分区数可配；现存分区及副本变更由运维执行，动态配置在启动时对账。命令重投跳过已 sent/终态，ACK 有限重试与人工重放保留终态语义；PostgreSQL 遥测完成标记支持后台补偿。投递租约过期后，设备可能再次收到相同命令 ID，需要在设备端去重。[命令执行与恢复](api-contract.md#execution-results)

`iot_kafka_setup_issue` 表示主题初始化状态。0 表示已就绪，1 表示仍在等待，2 表示配置冲突。新建主题时，在线 Broker 数不足会触发退避重试。节点就绪后自动恢复，副本数保持不变。已有主题的副本数与配置不符时会报告冲突。持续一分钟异常会触发 [Kafka 主题初始化告警](../monitoring/grafana/alerts/kafka-setup.json)。出现 2 时按实例检查日志，核对分区数、副本数与最小同步副本配置，修正后重启受影响的服务。初始化状态和进程就绪分别判断。运行中断另查发布错误与消费积压。

[总览看板](../monitoring/grafana/dashboards/iot-overview.json) 按最近 5 分钟统计。ACK 消息处理成功率包含幂等处理的重复消息和设备报告的执行失败。按时首次回执率与命令超时率共用分母，即按时首次回执数加超时数。设备执行成功率按首次落库的设备结果计算，包含迟到结果，排除重复回执。没有样本时比率留空。

### 积压与连接预算

每个 Core 最多同时发布 4 条不同设备的命令。同一设备尚在发布或退避中的有效命令会阻止后续命令抢先派发。数据库连接预算需要同时覆盖这些发布任务的领取、结果回写及超时扫描。

在 [Pipeline 看板](../monitoring/grafana/dashboards/iot-pipeline.json) 同时查看积压量、最老记录年龄、Kafka 消费组滞后、设备在线率、连接等待，以及从命令创建到首次设备结果的 P95/P99。延迟统计包含迟到结果，不包含无回执命令。在线率分母是拥有凭据的活跃设备，分子取五分钟内在线的设备。各副本先分别计算在线率，看板按数据库快照时间选择最新成功样本。活跃设备为零时不显示比率。共享积压量按副本取最大值。采集失败时检查采集状态，缺少样本不能按零积压处理。

生产配置的 HPA 按 CPU 扩缩容。Kafka 消费滞后持续增长时，先核对可用分区数和数据库连接余量，再对比扩容前后的处理速率。若消费滞后已下降，但 `iot_backlog_oldest_seconds{queue="tdengine"}` 仍在增长，检查 TDengine 写入和 PostgreSQL 回写错误。用 `sum by (kind) (rate(iot_device_worker_total{kind=~"telemetry|telemetry_compensate",result="ok"}[5m]))` 分别观察实时处理与补写速率。

已安装 KEDA 和资源指标服务时，可设置 `autoscaling.enabled=true`、`autoscaling.worker.keda=true` 和 `autoscaling.worker.prometheus`。这会替换 Worker 的 CPU HPA。使用只覆盖此部署的 Prometheus 地址。按 Kafka 消费滞后、TDengine 待写量与最老年龄、CPU 和内存扩缩容。副本上限不能超过主题分区数，缩容稳定窗口为 300 秒。遥测与命令两个消费组各自至少需要一个 Worker 提供完整采样。若任何一组没有有效样本，Kafka 扩缩容查询返回空结果，KEDA 将其视为指标错误，防止按不完整的总量缩容。

- 从 [Grafana 告警目录](../monitoring/grafana/alerts) 导入规则并配置通知策略。默认下发等待、离线扫描滞后超过 60 秒，时序写入、Webhook 等待超过 300 秒，有时序隔离记录或通知重试耗尽或 Kafka 单个消费组主题积压超过 10000 条，持续一分钟触发。按业务时效和现场吞吐调整。
- 每个 Worker 每 5 秒最多扫描 10 批离线设备，每批 100 台。Webhook 最多并发 4 个请求，同一告警按事件顺序投递。时序补偿领取至少两分钟前的未写记录，每页最多 128 条且载荷合计不超过 8 MiB。成功后间隔 100 毫秒继续领取，空闲或暂时失败后等待 30 秒。连续补写时，每推进 8 页或满 30 秒，在下一页领取前回查一次队首，以接管已到期的租约。
- 通过 `postgres.pools.<服务名>` 设置 `maxOpen`、`maxIdle` 和 `lifetime`，对应 `POSTGRES_MAX_OPEN_CONNS`、`POSTGRES_MAX_IDLE_CONNS` 和 `POSTGRES_CONN_MAX_LIFETIME`。默认空闲上限为 10 与最大连接数的较小值，空闲连接 5 分钟后回收，连接寿命 30 分钟。生产 HPA 上限下，三个业务库客户端最多合计 180 条连接。启用持久化人员目录和单副本 Agent 队列时可另占 72 和 5 条。按实际 PostgreSQL 实例合计，并为滚动发布、迁移和管理连接预留空间。

## 区域部署

各区域分别部署数据库、消息系统、对象存储、凭据、监控和模型服务。[区域示例](../charts/iot/values-regional.yaml)使用 `eu-west-1`。在本地 `region.yaml` 中填写实际镜像、域名、TLS Secret、服务账号和桶名。安装前按以下顺序渲染。

```sh
helm template iot charts/iot -n iot \
  -f charts/iot/values-production.yaml \
  -f charts/iot/values-regional.yaml \
  -f region.yaml
```

1. 按下节初始化数据库和 gRPC 证书。为 `iot-console` Secret 提供 `CONSOLE_CONFIG` 和 `CONSOLE_DB_DSN`。控制台只路由 `/console`。设备 API 和 [MQTT TLS](../deploy/emqx/README.zh-CN.md) 单独配置。PostgreSQL 和 EMQX 的等待地址与端口须与服务实际连接地址一致。
2. 设置 `kafka.topicMode=external` 时，先创建 `iot.telemetry`、`iot.command` 和 `iot.dlq`，应用只检查元数据和分区数。示例使用 6 分区、3 副本、最小同步副本数 2。两个业务主题的消息上限至少为 1 MiB，死信主题至少为 2 MiB，另需配置死信留存期。默认模式 `manage` 需要主题管理权限。
3. 启用 `kafka.tls=true`。接入 [MSK IAM](https://docs.aws.amazon.com/msk/latest/developerguide/configure-clients-for-iam-access-control.html) 时，设置 `kafka.sasl=MSK_IAM`、实际区域 `kafka.awsRegion` 和 IAM 接入地址。使用 PLAIN、SCRAM-SHA-256 或 SCRAM-SHA-512 时，在 `kafka.existingSecret` 中提供 `KAFKA_USERNAME` 和 `KAFKA_PASSWORD`。私有 CA 证书链放入 `KAFKA_CA_PEM`。运行 `dlq-replay` 时按 [.env.example](../.env.example) 设置相同认证参数。
4. 预先创建清单引用的服务账号，例如绑定 [EKS IAM 角色](https://docs.aws.amazon.com/eks/latest/userguide/iam-roles-for-service-accounts.html)。按服务授予 Kafka 主题和消费组权限。启用固件或归档时，`ota.auth=aws` 和 `archive.auth=aws` 分别使用 AWS SDK 凭据链，须提供 HTTPS 的 `S3_ENDPOINT` 和明确的 `S3_REGION`，移除静态 S3 密钥。网关和归档任务分别授权访问各自的桶。固件按需启用，生产归档任务初始暂停。
5. 启用 Agent 时可用 `alertAssistant.language=en`（`OPS_LANGUAGE=en`）生成英文后台报告。接入客户数据前核对模型、日志和通知的目标区域。上线前在目标区域验证登录、MQTT 命令回执、Kafka 恢复、签名固件读取和归档恢复。

### 控制台入口

为 `CONSOLE_CONFIG.users` 中的每个账号填写唯一的 `email`，包括初始管理员。创建本地账号时只校验邮箱格式和唯一性，不查询邮箱是否存在，也不发送验证邮件。

如需[持久化人员目录](console.md#启用持久化人员目录和操作审计)，启用 `console.managedAccess`，将网关的 `CONSOLE_DB_DSN` 配置为控制台运行账号。仅在目录为空时导入 `users`。之后，管理员在「人员与角色」维护其他本地账号的邮箱，按租户分配角色和单项权限。

如需 [OIDC 统一登录](console.md#oidc-统一登录)，登记外部 HTTPS 回调路径 `/console/api/oidc/callback`，在各副本共享的 `CONSOLE_CONFIG` Secret 中配置 `oidc` 的 `issuer`、`clientId`、`clientSecret` 和 `redirectURL`。保证网关能够访问身份提供方的发现、令牌和公钥端点。入口日志须排除回调查询参数。

签名的 ID Token 必须包含 `email`，且 `email_verified` 必须为布尔值 `true`。网关只按邮箱匹配账号，忽略大小写和首尾空格。只接入能验证邮箱归属、确保邮箱唯一且不重新分配邮箱的身份提供方。回收邮箱前先停用控制台账号。

持久化目录为新邮箱自动建档，默认待授权，可通过 `oidc.defaultTenants` 授予初始只读权限。静态模式仅允许 `users` 中登记的邮箱登录，不支持 `defaultTenants`。

EKS 示例使用 [AWS Load Balancer Controller](https://kubernetes-sigs.github.io/aws-load-balancer-controller/latest/guide/ingress/annotations/) 创建内网 ALB，仅监听 HTTPS 443。预先安装控制器，为 `ingress.host` 准备同区域 ACM 证书，由控制器[按域名发现证书](https://kubernetes-sigs.github.io/aws-load-balancer-controller/latest/guide/ingress/cert_discovery/)。使用 IP 目标模式时，负载均衡必须能访问 Pod 的 8080 端口。确认 `/readyz` 健康后，将内网 DNS 指向 ALB。

固件登记可能长时间没有响应数据。区域示例将 [ALB 空闲超时](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/edit-load-balancer-attributes.html)设为 310 秒，覆盖网关 300 秒的写入期限。自建集群的 HTTPRoute 将请求和后端请求超时均设为 310 秒，需要 Gateway API v1.2.0 或更高版本以及支持[路由超时](https://gateway-api.sigs.k8s.io/reference/api-types/httproute/#timeouts-optional)的控制器。额外的反向代理也需核对超时设置。

自建 Kubernetes 可以复用 Envoy Gateway 的 HTTPS 监听器。在生产配置上叠加以下设置。先安装 Gateway API 和控制器，在 Gateway 上配置域名、证书及允许接入的命名空间。Chart 仅创建 [HTTPRoute](https://gateway-api.sigs.k8s.io/guides/user-guides/http-routing/)，确认路由的 `Accepted` 和 `ResolvedRefs` 为真。MQTT 用独立的 TCP 负载均衡，固件下载使用独立的 HTTPS 源站或 CDN。

```yaml
ingress:
  enabled: false
gateway:
  enabled: true
  name: edge
  namespace: infra
  sectionName: https
  host: console.example.com
```

## 生产配置与数据库发布

Chart 按进程注入运行凭据。遥测接入读取 PostgreSQL 和 MQTT 凭据，Core 读取 TDengine 测点，Worker 另读 TDengine 及可选的租户告警 Webhook 配置。gRPC 两端各自只挂载 CA、本端证书和私钥。

Worker 按租户范围订阅 MQTT 回执和影子、处理 Kafka 消息、扫描离线规则及清理通知。配置告警通知时，`FLEET_WEBHOOK_TENANT` 必须在该范围内。只有省略 `deviceWorker.tenantIDs` 且不设置环境变量 `DEVICE_WORKER_TENANT_IDS` 时，Worker 才处理全部租户。

要限定范围，在 Helm values 文件中填写字符串列表。下例包含两个租户，`west,plant` 中的逗号属于租户 ID。

```yaml
deviceWorker:
  tenantIDs: ["factory", "west,plant"]
```

Helm 会把列表序列化为 JSON 数组。直接启动时可执行 `export DEVICE_WORKER_TENANT_IDS='["factory","west,plant"]'`。空值、`[]`、`null`、逗号分隔的字符串或非法租户 ID 都会导致 Helm 渲染或 Worker 启动时校验失败。

使用 `charts/iot/values-production.yaml` 叠加默认配置，替换其中的内部 DNS、镜像与 Secret。该配置启用 mTLS、四个 HPA、节点/可用区分散和 startup probes；Kafka 新 topic 为 6 分区、RF=3、min ISR=2。集群需提供 metrics-server 和足够故障域，现有 topic 的分区与副本需运维单独调整。调度分散采用 ScheduleAnyway，是软约束。

准备一个空 PostgreSQL 数据库。为业务服务、管理网关和启用告警分析的 Agent 分别预建无建表权限、互不继承的运行账号，授予数据库连接权限。用所有者的 `OWNER_DSN` 在仓库根目录执行一次[初始化 SQL](../db/init.sql)。示例中的账号名可替换，未启用的组件可省略对应参数。

```sh
PGOPTIONS='-c iot.app_role=iot_app -c iot.console_role=iot_console -c iot.agent_role=iot_agent' \
  psql "$OWNER_DSN" -X -v ON_ERROR_STOP=1 -f db/init.sql
```

同一事务创建全部表、索引、函数、触发器和遥测分区，并按参数授权。未指定的账号不会获授权限。业务账号访问业务表，控制台账号访问 `console_*` 表，Agent 账号只访问 `ops_alert_jobs`。三组连接使用同一库名和 schema。不要向运行账号授予整个 schema 的所有表权限。服务启动和死信重放均不执行建表。

即使暂停归档，Core 仍会直接读取遥测默认分区。初始化脚本为业务账号授予 `telemetry_records_overflow` 的只读权限。若 `iot_telemetry_storage_sample_up` 持续为 0，请查看 Core 日志，并用业务账号执行 `SELECT 1 FROM telemetry_records_overflow LIMIT 1` 核对权限。

命令重试使用 Idempotency-Key。排查遥测延迟或丢失时，用同一组 `tenant_id`、`device_id`、`msg_id` 核对三个位置。

| 确认点 | 能确认什么 | 下一步排查 |
|---|---|---|
| 发布端收到 EMQX 的 QoS 1 PUBACK | Broker 已接收该次发布，Modbus 边缘采集器会保留样本，直到设备 API 确认已收件或已永久拒绝。 | 收件表无记录时，先按设备和消息 ID 查 `telemetry_rejections` 中的拒绝原因。两表都无记录时，再查 Broker 会话和订阅、接入服务日志、接入死信。普通设备依赖 Broker 补投时，还需检查会话持久化和消息保留。 |
| PostgreSQL 的 `telemetry_records` 有对应行 | 平台已持久化原文，测点写入进度需另查。正常接入路径在 inbox 提交或识别到已入库的重复消息后向 Broker 确认。 | 看该行的 `tdengine_written`，再查 Kafka 遥测消费和 Worker 后台补偿。 |
| 对应行的 `tdengine_written=true` | Worker 已完成 TDengine 写入并记录完成标记。 | 若标记持续为 false，同时核对 Worker 写入、标记更新和补偿日志。时序写入成功但回写标记失败时也会出现 false。 |

仓库中的 EMQX 集群清单将每个订阅会话的等待队列限制为 8,192 条。按同时拥塞的会话数、平均载荷和消息元数据预算内存，先验证高峰期的余量。若 EMQX 出现 `dropped_msg_due_to_mqueue_is_full`，按接入订阅的客户端 ID 核查丢弃数，并与设备消息 ID、数据库收件记录逐条比对。按峰值速率、峰值持续时间和可用内存规划订阅队列。持续过载需扩充接入和数据库处理能力。要求端到端送达的设备应持久保存样本，按原消息 ID 补传，直到设备 API 确认收件或永久拒绝。

若多个接入副本同时重连，即使队列丢弃计数为 0，也要按客户端 ID 检查 EMQX 日志中的 `check_oom_shutdown` 和 `mailbox_overflow`。连接进程邮箱上限 `force_shutdown.max_mailbox_size` 与会话等待队列 `mqtt.max_mqueue_len` 独立。记录触发时的 `value` 和 `max`，按消息 ID 核对缺失，优先排查接入吞吐、PostgreSQL 等待及 Broker 资源。可在[本地压测](load-testing.md#全链路压测)中调整 `CAPACITY_MAILBOX`，在相同负载下对比不同邮箱上限。生产清单中 Core 节点内存上限为 1 GiB，Replicant 节点为 2 GiB，调整前先用实际载荷验证内存余量，保留过载保护。

Core 在命令创建事务提交后唤醒本副本的派发器。空闲时各派发协程共享每秒一次的领取检查，服务重启和跨副本恢复继续依赖数据库租约。

Worker 的 `/readyz` 检查 PostgreSQL 和 MQTT 订阅。另查 `iot_worker_component_up{component="mqtt"}`、`kafka_telemetry`、`kafka_command` 和 `tdengine_write`。两个 Kafka 值表示消费循环是否运行，需结合 `iot_kafka_setup_issue` 和消费滞后判断进度。`tdengine_schema` 表示时序表结构准备完毕，`tdengine_write` 记录最近一次写入结果，首次写入前没有样本。

[Kafka 位点采样失败](../monitoring/grafana/alerts/kafka-sample.json)与 [Broker 不可达](../monitoring/grafana/alerts/kafka-broker.json)分别持续 2 分钟时触发。任一副本、任一主题都可能触发。先检查面板上的实例与主题，再区分元数据请求失败和消费组位点读取失败。

[连续拉取失败](../monitoring/grafana/alerts/kafka-fetch.json)要求失败计数至少为 5，且最近 2 分钟内仍在变化，该条件持续 2 分钟才触发。[积压且消费停滞](../monitoring/grafana/alerts/kafka-stalled.json)按 `kind` 区分遥测和命令，只有存在积压且所有副本最近 1 分钟均未拉取到该类消息，持续 5 分钟才触发。空闲主题不会单凭时间戳过旧触发告警。

[分区提交停滞](../monitoring/grafana/alerts/kafka-partition-stalled.json)逐个跟踪有积压的分区。即使其他副本正常拉取，任一分区的提交位点超过 5 分钟不变且该条件持续 1 分钟，也会触发告警。在面板 33 按消费组、主题和分区定位。位点变化、积压清空、采样失败或 Worker 重启都会重置该观测副本的计时。采样中断时请同时检查采样失败告警。

补写遇到永久拒绝时，`iot_device_worker_total{kind="telemetry_compensate_batch",result="split"}` 每拆分一次批次计一次。它反映额外写入开销，不能用于统计拒绝的记录数。

在 IoT Pipeline 看板按 Worker 实例排查。`iot_kafka_broker_reachable` 表示最近一次积压探测是否收到 Broker 元数据响应。只有 `iot_kafka_lag_sample_up=1` 时才能使用积压数。`iot_kafka_consecutive_fetch_errors` 在成功取到消息后清零。`iot_kafka_last_fetch_timestamp_seconds` 在首次取到消息前为 0，空闲主题的时间戳也不会推进。

按 `iot_pipeline_duration_seconds` 的 `stage` 分组，对比 `pg_acquire_command_ack`、`pg_acquire_command_admission`、`pg_acquire_receipt` 和 `pg_acquire_compensation`。获取连接耗时包括池内等待、建连和连接检查，行锁等待计入后续 SQL。各路径共享连接池。

实时批处理按 `result` 查看 `iot_device_worker_total`。`kind="telemetry_batch"` 统计批数，`hit` 表示批写成功，完成标记另查 `mark_error`。`kind="telemetry_batch_rows"` 统计这些批次覆盖的行数，两者的速率之比是平均批大小。若整批均已在 PostgreSQL 收件，TDengine 暂时不可用时记为 `deferred`，提交 Kafka 位点并由后台补偿。此时尚未完成时序写入。批量读取失败、收件未匹配或需要定位永久拒绝时，`kind="telemetry_receipt",result="reread"` 统计实际回到逐条收件读取的次数。用 `iot_pipeline_duration_seconds_count` 的 `telemetry_receipt` 和 `telemetry_complete` 阶段核对读写操作量，一次操作可包含多条 SQL。

补偿按载荷和测点数量分批写入，成功后批量确认。永久拒绝时二分定位异常样本。临时失败时保留已尝试批次的租约，只释放尚未尝试且租约未变的后续批次。`iot_backlog_records{queue="tdengine_leased"}` 是待写总量中的持租约子集，不能与总量相加。对应的 `iot_backlog_oldest_seconds` 从收件时间起算。

补偿副本分批领取短租约，Worker 退出后，未完成记录在租约到期后可由其他副本接管。按 `result` 查看 `iot_device_worker_total{kind="telemetry_compensate"}`，可分别统计永久写入拒绝、暂时写入失败、扫描失败和完成标记失败的尝试次数。在业务库执行以下查询可获得已达到补偿年龄的实际积压行数和最老记录年龄。服务恢复后重复查询可观察积压清空所需的时间。

```sql
SELECT count(*) AS pending_rows, now() - min(received_at) AS oldest_age
FROM telemetry_records
WHERE NOT tdengine_written AND tdengine_rejection IS NULL AND received_at <= now() - interval '2 minutes';
```

`iot-tdengine-rejected` 直接检查收件记录，即使隔离发生在补写阶段、没有 Kafka 死信也会告警。在业务库用 `psql` 查询指定租户最早的 100 条隔离记录。

```sql
\set tenant demo
SELECT device_id, msg_id, received_at, tdengine_rejection, tdengine_dlq_sent
FROM telemetry_records
WHERE tenant_id = :'tenant' AND tdengine_rejection IS NOT NULL
ORDER BY received_at, id
LIMIT 100;
```

Worker 将永久拒绝的记录单独计入 `iot_backlog_records{queue="tdengine_rejected"}`，自动补偿会跳过这些记录。按 `tdengine_rejection` 区分字段错误（`invalid_field`）和时间范围错误（`timestamp_range`）。重复消费隔离记录只会补发尚未确认的死信。若 Kafka 已确认、PostgreSQL 标记尚未提交时进程退出，同一隔离事件可能产生多条 Kafka 记录。控制台在一次查询范围内按租户、设备、消息 ID 和拒绝原因合并。外部消费者可按 `eventId` 去重，投递计数仍包含重发。修复原因后，用 `tenant_id`、`device_id` 和 `msg_id` 定位单条记录，同时设置 `tdengine_rejection=NULL` 和 `tdengine_dlq_sent=false`，再核对 `tdengine_written`。

每设备子表以原始毫秒时间戳和消息 ID 为复合主键。同毫秒不同消息分别保留，同一消息补写仍只有一行。启动时 Worker 检查超级表的复合主键。全新部署使用空时序库。数值列、数据生命周期与高可用容量按业务规划。

`telemetry_records` 按 UTC 收件月份分区，`telemetry_receipts` 独立去重，`telemetry_minutes` 支持滚动总览。初始化会预建到未来第三个月，未覆盖的时间进入默认分区。生产配置默认启用独立的 `telemetry-partitions` CronJob，每日 UTC 01:20 执行 `telemetry-partitions`。部署前创建 `partitions.existingSecret`（默认 `iot-partitions`），只提供有权创建业务库分区的 `POSTGRES_DSN`。该任务无需 S3 权限，也不会删除数据。若由外部系统管理，设置 `partitions.enabled=false` 并至少每月执行一次 `SELECT prepare_telemetry_months();`。错过维护的月份若已有数据进入默认分区，则保留原位。原文自动清理默认关闭。

Core 每 30 秒采集存储指标。先确认 `iot_telemetry_storage_sample_up=1`。默认分区记录数上限显示为 10,001，达到上限表示至少有这么多条。Grafana 默认对分区溢出、归档运行失败、最早可归档样本超出保留期 1 小时、原文、回执和模型拒收表合计一小时净增超过 10 GiB 告警，持续 5 分钟触发。按现场磁盘预算调整增长阈值。归档暂停时不判断归档超期和失败。归档进程无法连接数据库或被强制终止时可能无法记录结果，仍需检查两个 CronJob 的最近运行状态。

### 启用遥测归档

本地默认不创建任务。生产和区域配置会创建 `telemetry-archive` CronJob，初始为 `archive.enabled=true`、`archive.suspend=true`。暂停只影响上传和清理，分区维护继续运行。若已有环境需要保持任务运行，部署前在环境配置中明确设置 `archive.suspend=false`。

创建独立的私有桶，将 `archive.bucket`（`S3_ARCHIVE_BUCKET`）设为实际桶名，并与 `ota.bucket`（`S3_FIRMWARE_BUCKET`）区分。归档目录按对象键定位文件。更换归档桶前按原键复制并校验已有对象，恢复工具也要使用对应的桶名。在 `archive.existingSecret` 指向的 Secret 中提供 `POSTGRES_DSN`、`S3_ENDPOINT`、`S3_REGION`。仅在 `archive.auth=static` 时添加 `S3_ACCESS_KEY` 和 `S3_SECRET_KEY`，临时凭据另需 `S3_SESSION_TOKEN`。归档账号需要业务库归档相关表的读写权限（含 `telemetry_archive_coverage`、`telemetry_archive_status` 和 `telemetry_archive_failures`）、桶内条件创建和读取权限。禁止覆盖、删除，桶的生命周期按业务恢复期设置。默认每 15 分钟运行一次，每轮最多 1,200 批。每批限一个租户、一个 UTC 收件日、10,000 条和约 32 MiB 未压缩 JSONL。按平均每条 S 字节计算，调度上限约为每秒 `1200 × min(10000, floor(33554432 / S)) / 900` 条。8 KiB 和 16 KiB 对应约 5,461 和 2,731 条/秒。每秒 2,500 条且平均 8 KiB 时，每轮至少需要 550 个满批，预留一倍余量需 1,099 批。实际容量取决于平均批量、上传回读耗时和任务运行时间。任务不重叠，超过调度间隔会错过下一轮。

仪表盘显示最近一批的未压缩字节吞吐、平均 JSONL 记录大小和待重试租户数。积压清空时间按最老样本超期秒数除以最近一小时的下降速率估算。需要一小时前和当前均有超期样本、趋势下降且无失败。数据间断、租户切换和流量变化都会影响估算，不用它承诺恢复时间。归档采用快速 gzip 压缩，大载荷请结合[并发基准](load-testing.md#归档与写入并发)和实际存储带宽评估。

手动和定时归档共用一份 4 分钟的数据库租约。每次任务有独立代次，每批开始和清理前续租。并发任务遇到 `archive already leased` 会退出，不改写运行中任务的结果。失去租约的任务不能发布最终状态。检查待重试租户或刷新流量统计失败时停止后续维护，已登记的租户退避不阻止清理。每批在事务外压缩、上传并回读，单批处理期限为 3 分钟。提交时检查租约代次、原文版本及回执数。进程在上传后中断可能留下未登记对象，等待租约过期后重试。手动导出与自动归档使用相同的 JSONL 字段，包含 `measurements`。手动导出保留原文。分钟汇总、回执和拒收记录分别按每批最多 10,000 条清理。

去重回执到期后，重放相同数据可能生成已登记的对象键。任务先从 S3 回读对象，再核对 PostgreSQL 归档目录。两项校验都通过后才清理本次重放的原文，已登记对象只计数一次。两类失败都会保留该批原文。

- **S3 回读失败。** 读取出错，或字节数、SHA-256 不符（`stored object checksum or size mismatch`），会中止整轮任务，不增加租户失败次数。重试前先核对桶、对象键和实际对象内容。
- **归档目录冲突。** 回读通过后，若对象和批次的 SHA-256、字节数、样本数或起止时间与目录不符（`archive manifest mismatch`），任务回滚该批事务。在 `telemetry_archive_failures` 登记该租户的重试后，其他租户可以继续使用剩余批次。按 `tenant_id` 和 `object_key` 核对 `telemetry_archives` 中的记录。

未限速时，一批 JSONL 达到 32 MiB 字节预算后，任务可以在压缩和上传期间预读同一租户、同一 UTC 日的下一页。最多缓存一页，上传、回读校验和数据库提交依次进行。下一批重新检查租约和最早可归档记录，顺序变化时丢弃预读结果。预读失败会回到正常读取路径。日志中的 `prefetched=true` 表示本批命中预读，`read` 仅计算前台读取和等待预读的耗时。

实时写入受归档影响时，可设置 `archive.mibPerSecond`（命令行 `-ship -mib-per-second=N`）。默认值 0 关闭节流。正整数按未压缩 JSONL 的 MiB/s 控制连续两批的启动间隔。首批立即执行，批内仍可能出现 I/O 峰值。每批耗时抵扣等待时间，等待不占用数据库事务或下一批的处理期限。单批吞吐不含等待时间。

先估算到期原文的字节速率，再留出追赶积压的余量。检查 `archive.batches` 与任务的一小时执行期限。例如每批 32 MiB，限速 8 MiB/s 时，1,200 批约需 80 分钟。应减少单轮批数或提高限速，同时检查全天净增量及最老样本超期时长。

在 Grafana 查看最近一小时平均归档速度和最近任务的 24 小时净增量。`iot_telemetry_archive_net_due_24h` 按完整分钟统计跨过原文保留期的样本减去已核验归档量，包含尚未完成时序写入的样本。正值持续且超期时长增长时，用 `iot_telemetry_archive_batch_seconds` 和任务日志核对耗时与批量。暂停或任务失败时，先检查指标新鲜度。

如果归档时在线写入变慢，先对照检查点日志、WAL 同步耗时、数据文件读写和宿主机换页量。为数据库连接、后台维护和文件缓存预留内存。对象存储与数据库共用主机时，分别核算内存和磁盘带宽。用实际保留期和载荷跨多个检查点复测后再调整生产参数。

自动归档在内存中压缩，每批 JSONL 最多 32 MiB，换行也计入。任务可以预读下一页，内存预算需覆盖两页原文、当前压缩结果和运行时开销。上传与回读校验通过后，任务才会在同一事务中删除该批原文并更新回执。

归档落后时，先比较成功批次日志中的四段耗时。`read` 包括数据库读取及 JSONL 准备，`encode` 包括内存压缩和哈希计算，`object` 包括上传与回读校验，`finalize` 是删除已校验原文和更新回执等操作所在的数据库事务。批次总耗时还包含租约续期，批间限速等待单独计算。

观察 `iot_telemetry_archive_batch_samples`、`iot_telemetry_archive_batch_bytes` 和 `iot_telemetry_archive_batch_seconds`，分别记录最近一个非空批次的条数、未压缩字节数和处理秒数。字节数除以条数或耗时可估算记录大小或处理速率。清空时间约为待归档条数除以实际归档速率与新增到期速率之差。差值不为正时积压无法清空。另查 `iot_telemetry_archive_failed_tenants`、`iot_telemetry_storage_bytes{store="coverage"}` 和 `iot_database_snapshot_duration_seconds`，跟踪失败租户、覆盖表增长与各副本统计成本。

告警与诊断只使用最近 120 秒内成功的最新存储快照。采样失败或过期持续 5 分钟触发 `iot-storage-sample`，所有副本无有效快照时另触发 `iot-storage-unavailable`。先检查数据库与采集链路，再判断归档状态。

留存一天固定按 24 小时计算。只有明确的租户数据错误才写入 `telemetry_archive_failures`。依次退避 15、30、60 分钟，之后每次 60 分钟。其他租户继续使用剩余批次，失败计入上限，存在未恢复租户时任务返回失败。核对 `tenant_id`、`attempts`、`failed_at`、`retry_at` 和任务日志，成功归档后自动清除对应记录。进程取消、批次超时、磁盘、对象存储、数据库提交或租约异常会停止本轮任务，不增加租户失败次数。

`iot_telemetry_archive_last_finished_timestamp_seconds` 包含成功和失败任务，`iot_telemetry_archive_last_success_timestamp_seconds` 只计完整成功，空批次任务也能更新。0 表示暂无记录。启用后，距离上次完成超过 `archive.staleAfterSeconds`（默认 4,500 秒）或从未完成，持续 30 分钟触发 `iot-archive-stale`。暂停时不触发。更改调度频率时同步调整阈值，预留最长执行时间。

`-ship` 会清理已核验的在线原文。默认保留 30 天原文、90 天去重回执，按收件时间计算。回执保留期应覆盖最长断网和重放窗口，期满后不能保证旧消息去重。已隔离、未完成或仍被补偿任务占用的记录不会清理。上传后回读并核对字节数和 SHA-256，随后在同一事务登记目录、标记回执并删除对应原文。失败重试复用同内容对象。回退到 PostgreSQL 查询时，按租户、设备和时间口径核对原文。每个 UTC 日保留已归档样本的首末时间，即使去重回执到期也会保留。查询与该范围重叠时保守地报错，避免返回残缺数据。按收件时间分析实时告警时排除历史补传。

模型校验未通过的遥测单独保存在 `telemetry_rejections`，不进入有效遥测归档。归档任务需要该表的查询、更新和删除权限。运行 `-ship` 时，超过 `rawDays` 的拒收记录会清空载荷，消息 ID 和原因保留至 `receiptDays`，供设备查询拒收回执。任务暂停时也暂停清理。通过 `iot_telemetry_storage_bytes{store="rejections"}` 观察表及索引占用。清理释放的空间可供 PostgreSQL 重用，磁盘占用不一定立即下降。

先在隔离数据库和测试桶执行以下命令，使用超过原文保留期的已完成记录。从归档目录取得 `OBJECT_KEY`，核对恢复文件的消息 ID、测点值和行数，并确认未完成的样本仍在库内。按实际断网与重放时长设置 `archive.rawDays`（至少 7 天）和 `archive.receiptDays`（大于原文天数）。验证通过后，在环境配置中设置 `archive.suspend=false` 并重新部署，检查首轮任务及归档目录。

```sh
go run ./cmd/telemetry-archive -ship -raw-days=30 -receipt-days=90 -batches=1
go run ./cmd/telemetry-archive -restore "$OBJECT_KEY" -tenant demo -out ./restored.jsonl.gz
```

从「设备工作台 → 遥测归档」复制对象路径。恢复命令校验后生成新文件，生产库保持不变。Grafana 数据链路看板显示在线表、回执和归档字节数以及最近归档时间。

仅需手动导出在线原文时，可按租户选择已结束的 UTC 时间窗。通过 `POSTGRES_DSN` 提供只读连接，按 `received_at` 取左闭右开区间，每次最多 31 天。输出是压缩的 JSON Lines，每行一条已完成时序写入的收件记录。工具不会覆盖已有文件或删除在线数据。

```sh
go run ./cmd/telemetry-archive -tenant demo \
  -from 2026-12-01T00:00:00Z -to 2026-12-02T00:00:00Z \
  -out demo-20261201.jsonl.gz
gzip -t demo-20261201.jsonl.gz
gzip -dc demo-20261201.jsonl.gz | wc -l
shasum -a 256 demo-20261201.jsonl.gz
```

核对解压行数与 `exported`、压缩文件摘要与 `sha256`。`skipped` 表示窗口内尚未完成写入的记录，包含隔离记录。补写完成或有延迟收件时，用新文件名重导该窗口，按租户、设备和消息 ID 核对。恢复演练先导入隔离环境，抽查测点和时间范围。归档只保存遥测，不包含台账、告警或去重所需的全部状态，仍需整库备份。

租户总览读取 PostgreSQL 分钟计数和边界分钟的收件记录。测点查询优先读取 TDengine。时序写入积压或查询失败时，只有原文仍覆盖整个查询窗口，才可使用 PostgreSQL。分别测试正常和降级路径。以目标设备数、实际采样率和留存天数准备数据，在持续写入时并发查询总览、长时间窗曲线并导出 CSV。对照既有 216 万行基线，核实实际写入速率、各项 P95 及表和索引增长是否符合部署目标。[混合负载测试步骤](../CONTRIBUTING.md#console-and-database-regression-tests)

重放 `command.ack` 时通过 `POSTGRES_DSN` 提供命令和回执表的读写凭据。

worker 对合法 ACK 仅在 PostgreSQL 或 DLQ 保存成功后确认，双失败时保留未确认状态并报错退出。
断连或副本替换后的重投依赖 EMQX 会话及共享订阅投递策略，应用手动确认本身不提供 broker 持久化。

### 命令、回执和事件留存

遥测归档任务不清理命令。上线前按租户约定在线查询、审计、幂等键重试和设备离线重发的最长周期，取最大值作为最短在线留存期。按下列查询记录每日增长，按峰值日增量和留存天数估算容量，另留 WAL、索引维护与备份空间。

```sql
SELECT relname, n_live_tup, pg_total_relation_size(relid) AS bytes
FROM pg_stat_user_tables
WHERE relname IN ('commands', 'command_ack', 'command_events')
ORDER BY relname;
```

仅将 `acked`、`failed`、`timeout`、`expired` 终态列为候选。从命令更新时间、最后回执时间和最后事件时间中的最晚者起算。排除有租约、待通知、存在 OTA 目标引用或处于审计保留期的记录。按租户和 UTC 日期将三张表按命令 ID 成组归档，核对数量和校验和，再在隔离库恢复抽查。

当前不自动删除。删除命令会级联删除回执和事件，同时释放幂等键。清理前须在事务内锁定命令复核条件，并确保旧键和迟到回执不再重放。无法限制重试周期时，先保留独立的幂等与回执索引。

## 运维 Agent

构建当前版本（`make image`），生产环境将镜像推送到集群可用的仓库并设置 `images.app`。Agent 使用独立 ClusterIP 服务，端口 8084。四个业务服务可独立部署。

1. 为每个租户分别生成运维令牌和命令只读令牌。在 management-api 使用的现有 Secret 中添加 `MANAGEMENT_COMMAND_READ_TOKENS`，值为 `{"<只读令牌>":"factory"}`，并滚动更新 management-api。本地脚本接受 `IOT_MANAGEMENT_COMMAND_READ_TOKENS`。只读凭据仅能 GET 该租户的一条命令。
2. 在同一命名空间创建专用 Secret `iot-ops-agent`。键 `OPS_TENANTS` 的值为 `{"factory":{"operatorToken":"<运维令牌>","managementToken":"<只读令牌>"}}`。模型需要鉴权时，将 `LANGUAGE_MODEL_KEY` 存入 `languageModel.existingSecret` 指定的共享 Secret。免鉴权模型可省略该配置项。轮换 Secret 后滚动更新使用它的 Deployment。
3. 将下列 values 合并到已有部署参数。所有地址以 Pod 实际可达的服务为准。模型 URL 是兼容 Chat Completions 的 API 根路径，通常以 `/v1` 结尾。使用自部署或云端模型均可。Prometheus、Tempo 和模型可独立启用。

```yaml
alertAssistant:
  enabled: true
  existingSecret: iot-ops-agent
  prometheusURL: http://prometheus.observability:9090
  tempoURL: http://tempo.observability:3200
languageModel:
  url: http://inference.models:8000/v1
  name: your-installed-model
  existingSecret: iot-language-model  # optional
tracing:
  batcher: otlpgrpc
  endpoint: tempo.observability:4317
  sampler: 0.1
```

使用现有 Helm 环境参数发布，或本地通过 `IOT_VALUES_FILE=/path/to/ops-values.yaml scripts/helm-deploy-local.sh` 部署。若只改 tracing 配置，请滚动更新业务 Pod。联调可临时将采样率设为 1。Tempo 导出与索引存在延迟，查不到 span 时仍可根据持久化状态诊断。Grafana 可添加类型 Tempo 的数据源，使用同一查询地址。本地 Compose profile `tracing` 使用单实例、24 小时保留期；跨 Pod 访问时，使用受控网络上的可达地址，按需显式设置 `TEMPO_BIND_IP`。

诊断只会向模型发送用户自填的问题、已确认结论、阶段和指标；问题原文会发送给配置的模型，请勿在其中包含设备密钥。模型输出仅用于建议。Agent 不挂载 Kubernetes 服务账号令牌。部署时为凭据和数据流配置内部 TLS 或服务网格；Prometheus 与 Tempo 查询 URL 适用于可信内部网络或已鉴权的内部代理。

## Grafana 自动告警分析

平台值班人员可从控制台左侧「AI 告警助手」查看报告并追问。按[控制台配置](console.md)设置平台级账号权限和独立凭据。仅在控制台接收补充分析时可省略两个外部渠道的配置。

告警会话使用模型的 JSON 对象输出模式选择固定工具。设备查询沿用当前登录租户授权；修改 MQTT 设备采样周期还需要租户的 `shadow:update` 权限和一次单独确认。写入由管理网关调用 Core，Agent 使用现有只读取证凭据。启用 `console.podLogs=true` 后，网关通过命名空间 Role 列出 Pod 并读取日志。单条重放使用 `console_dlq_replays` 表，还需允许网关读取死信主题、写入已配置的业务主题。物模型指令和死信重放分别要求 `command:send` 和 `dlq:replay`，均需人工确认。[会话操作说明](console.md#ai-告警助手)

原始告警由 Grafana 联系人直接发送。一个联系人可组合钉钉、企业微信、邮件、Slack、Microsoft Teams 和通用 Webhook。自建 Grafana 使用邮件时先配置 SMTP。另加一个指向 Agent 的 Webhook，即可按服务和时间窗生成补充报告。报告可在控制台查看，也可由 Agent 同时投递到钉钉机器人和 HTTPS 通知网关。[Grafana 联系人配置](https://grafana.com/docs/grafana/latest/alerting/configure-notifications/manage-contact-points/)

1. 在[数据库初始化](#生产配置与数据库发布)时指定 `iot.agent_role`，授予 Agent 运行账号 `ops_alert_jobs` 的读写和删除权限。
2. 在 Agent 专用 Secret（默认 `iot-ops-agent`）中增加 `OPS_ALERT_DSN`（运行账号 DSN）、`OPS_GRAFANA_TOKEN`（独立随机 Bearer 凭据）。启用钉钉补充通知时设置 `OPS_DINGTALK_URL`（包含机器人 access_token 的完整 URL）。加签机器人另外设置 `OPS_DINGTALK_SECRET`。若启用关键词校验，放行「IoT 告警补充分析」。接入通知网关时设置 `OPS_REPORT_WEBHOOK_URL` 为 HTTPS 端点，按需设置独立 Bearer 凭据 `OPS_REPORT_WEBHOOK_TOKEN`。两种渠道可以同时启用。通过 Secret 管理工具写入这些值；轮换后滚动更新 Agent。
3. 设置 `alertAssistant.enabled=true`、`alertAssistant.alerts.enabled=true` 和 Pod 可访问的 `alertAssistant.prometheusURL`。按需配置 `alertAssistant.tempoURL` 和共享的 `languageModel`。仅启用告警时可省略 `OPS_TENANTS`。使用当前环境的 Helm values 发布。
4. 在 Grafana 的「告警 → 联系人」中打开规则使用的联系人，保留已有通知渠道，再添加指向 Agent 的 Webhook 集成。使用默认 Grafana JSON、POST、Bearer，凭据填 `OPS_GRAFANA_TOKEN`，启用恢复通知。集群内地址为 `http://ops-agent.iot.svc:8084/api/v1/webhooks/grafana`。本地 Compose 可在部署使用的上下文运行 `COMPOSE_PROFILES=ops-alerts scripts/port-forward-local-monitoring.py` 启动转发，地址见[联系人样例](../monitoring/grafana/notifications/ops-agent-contact.json)。使用样例时，将 `name` 设为告警规则实际使用的联系人名称。通过 API 配置时，在内存中补入 `settings.authorization_credentials`。跨信任边界使用 HTTPS 或服务网格。保留 Max Alerts 为 0，按告警规则分组，每组最多 128 个实例。
5. 用仓库的 healthz QPS 规则做联调。提高测试请求速率后，先检查原始通知，再检查包含服务、UTC 时间窗和证据的补充通知。Grafana 的通用 TestAlert 不属于受支持的规则，会返回 204。恢复通知按恢复时刻重新取证。

规则由 `rule_uid` 标签识别。已有同名规则可直接使用；自定义过标题的实例请添加对应的规则 UID 标签。积压规则取触发或恢复时刻的数量或时长，管理 API 的 5xx、healthz QPS 和死信规则取此前五分钟的平均速率。Agent 查询同一服务与时间窗的 Tempo 错误链路，最多五条。死信有已识别的 job、stage 时缩小指标范围。原始注解、业务载荷和任意标签不会送入模型。

HTTP 202 表示本组中受支持的告警已持久化。共享队列按「规则、指纹、本次开始时间、触发/恢复」去重，处理记录在结束后保留七天。控制台「AI 告警助手」显示每份报告的投递状态，部分送达时可在会话中查看剩余渠道。入队时记录启用的渠道。钉钉响应 `errcode=0` 确认送达。每个事件最多领取六轮，进程中断也消耗一轮。重试复用已保存的报告并跳过已确认的渠道。第六轮租约失效后停止外发，若分析或渠道结果尚未确认，`delivery_unknown` 为真。再次联系接收端前先按事件 ID 核对。远端已收取消息但回包丢失时可能重复送达。检查队列中 `finished_at IS NOT NULL AND cardinality(pending_channels) > 0` 的记录及 Agent 日志可定位最终失败。

### 报告 Webhook

Agent 向接收端 POST JSON。任意 HTTP 2xx（含空响应 204）均视为成功，重定向按失败处理。接收端应按 `eventId` 去重后再分发。触发和恢复各有独立 ID，未知阶段会省略 `stage`。分析正文 `analysis` 包含已保存的证据和可选的模型建议。

```json
{
  "eventId": "524cbec543571c34bef7d7a93865fbb2cd79e18348319296fca60ef3f03d0ed5",
  "alert": {
    "rule": "iot-dlq-writes",
    "service": "device-worker",
    "stage": "telemetry.decode",
    "status": "firing",
    "at": "2026-12-01T02:00:00Z"
  },
  "summary": "DLQ 正在产生死信",
  "analysis": "IoT 告警补充分析 · 触发\n…"
}
```

联调时，用受支持的规则触发一次告警并让它恢复。网关应收到两个不同的 `eventId`，各自对应 `firing` 和 `resolved`。若网关暂时返回 503，恢复后应收到相同 ID 和正文的重试。已确认成功的钉钉渠道会被跳过。
