# 压测指南

[项目首页](../README.zh-CN.md) · [本地开发与部署](local-development.zh-CN.md) · [生产部署](production-deployment.zh-CN.md)

## 最新实测结果

每个场景只保留最近一次实测。6.35 的万设备长测已完成全部对账，严格验收仍有 17 个窗口未达标。

| 场景 | 实测版本 | 严格验收 |
| --- | --- | --- |
| 万设备混合负载与多租户归档并发 | 6.35 | 4 / 4 个窗口通过，归档对账通过 |
| 归档与写入并发 | 6.34 | 单项短测，对账通过 |
| 万设备混合负载 120 秒 | 6.27 | 4 / 4 个窗口通过 |
| 万设备每秒 2,500 条遥测，两轮各 120 秒 | 6.29 | 8 / 8 个窗口通过 |
| TDengine 补偿批量写入 | 6.26 | 单项基准，未覆盖全链路 |
| 万设备混合负载 24 小时 | 6.35 | 2,863 / 2,880 个窗口通过，严格验收未通过 |

每轮设备压测从空库启动，使用持久卷和 6 个 Kafka 分区。平台与发流器分别分配 CPU，共享内存和磁盘。每 30 秒计算一次 P95，表中列出各项延迟的最慢窗口值。

### 万设备混合负载与多租户归档并发

在下方第一组混合负载命令前加 `CAPACITY_ARCHIVE=1`，去掉 `-reconnect`。三个测试租户各预置 10,000 条已完成时序写入、收件已满 40 天的原文，每条包含约 8 KiB 可高度压缩的重复数据。混合发流开始后每 5 秒领取一批，约前 45 秒内完成 9 批上传、回读校验和提交。归档目录和保留回执均为 30,000 条，到期原文剩余 0 条。

120 秒内核验 20,040 条遥测、2,400 条命令回执和 11,171 次状态查询，最慢窗口的 P95 分别为 81.74、68.39 和 3.99 毫秒。无重复投递或回执错误。该场景使用本地对象存储，未覆盖持续积压或跨区域传输。

### 归档与写入并发

在隔离的 PostgreSQL 和本地 S3 兼容存储上预置 10 万条同一租户的到期原文，每条仅含一个 SOC 测点。归档期间每 100 毫秒向原文表插入 250 条新数据。连续处理 10 个满批，平均每批 184.08 毫秒，实测每秒归档 54,324 条、插入 2,580 条。核对了回执归档数及保留的新数据量。

计时包含压缩、上传、回读校验和数据库提交，排除预置数据、调度等待与其他队列清理。该短测直接写入数据库，不经过 MQTT 和 Worker。当前调度上限随条数及字节数变化，详见[生产部署](production-deployment.zh-CN.md)。尚未验证云端对象存储和多租户持续归档能力。

在项目根目录设置 `IOT_POSTGRES_TEST_DSN` 指向隔离测试库，执行 `bash scripts/tests/storage.sh --benchmark-archive`。脚本会新建并清理临时对象存储，测试结束时删除测试 schema。

### 万设备混合负载

2 个接入副本各允许 10 条 PostgreSQL 连接，搭配 2 个 Worker。每秒计划发送 167 条遥测和 20 条命令，1 个客户端每隔至少 10 毫秒查询一次设备状态。每个窗口完成对账后再进入下一窗口，累计发流 120 秒。

| 业务 | 核验数量 | 最慢窗口 P95 |
| --- | ---: | ---: |
| 遥测完成 | 20,040 | 43.34 ms |
| 命令回执 | 2,400 | 19.60 ms |
| 状态查询 | 11,311 | 1.78 ms |

四个窗口均通过严格验收，未检测到跨窗口迟发、重复投递、HTTP 重试或 ACK 错误。10,000 台设备首次重连全部成功，用时 95.27 秒。EMQX 未记录邮箱溢出关闭或会话队列丢弃。

第三个窗口的遥测和命令 P99 分别为 116.94 ms 和 94.04 ms。两个 Worker 的业务连接池等待计数均为 0。一个 Worker 启动时记录了一次 TDengine 初始化失败，重试后恢复。

### 最近一次完整的 24 小时混合负载

沿用上述万设备混合负载，累计发流 24 小时，发流器计时含逐窗对账约 24 小时 58 分钟。**数据核验通过，严格验收未通过。** 2,880 个窗口中 2,863 个达标，通过率 99.41%。

| 业务 | 核验数量 | 最慢窗口 P95 |
| --- | ---: | ---: |
| 遥测完成 | 14,428,800 / 14,428,800 | 2,745.10 ms |
| 命令回执 | 1,728,000 / 1,728,000 | 2,816.46 ms |
| 状态查询 | 8,162,155 | 7.23 ms |

17 个窗口共 218 条遥测在计划窗口结束后才开始发送，其中两个窗口另有 11 条命令迟发。第 2,855 个窗口同时出现遥测和命令 P95 超过 2 秒。其余 16 个未达标窗口均因迟发。状态查询无错误。

第 2,855 个窗口的遥测发流调度延迟 P95 为 500.99 ms，从实际发送到完成写入的 P95 为 2,417.99 ms。命令对应指标为 209.61 ms 和 2,780.15 ms。同一窗口内，数据库记录了一次命令状态更新等待事务锁约 1.64 秒。

第 2,853 至 2,855 个窗口期间出现 5 次超过 60 秒的采样间断，最长 984 秒。系统日志确认期间发生休眠。本轮只能证明累计发流量，不能证明连续 24 小时无中断，也无法将峰值延迟归因于单一组件。

10,000 台设备首次重连全部成功，用时 115.28 秒。全程未检测到重复下发、回执错误、HTTP 重试、EMQX 邮箱溢出或队列丢弃。该场景未并发执行归档任务。

### 命令 WAL 写入量

在独立 PostgreSQL 16 实例上运行两轮[命令写入基准](#命令写入基准)，每轮按顺序完成 1,000 条命令。按 WAL 插入位置差计算，两轮均为每条 4,889 字节。该基准覆盖命令创建到回执落库的数据库操作，未测量网络消息投递或数据库阻塞时的成功率。

### 高频连续发流

3 个接入副本各允许 4 条 PostgreSQL 连接，搭配 3 个 Worker。每秒计划发送 2,500 条遥测、1 条命令和 1 次状态查询，连续发流 120 秒。EMQX 每个连接的在途消息上限为 32，会话队列上限为 8,192。每个连接进程的邮箱上限为 4,096。

6.29 从空库独立运行两轮，8 个窗口均达标。每轮核验 300,000 条遥测、120 条命令回执和 120 次状态查询。未检测到跨窗口迟发、重复投递、ACK 错误、HTTP 重试、EMQX 邮箱溢出或队列丢弃。

| 轮次 | 各窗口遥测完成 P95（按发流顺序，ms） | 命令回执最高 P95 | 状态查询最高 P95 |
| --- | --- | ---: | ---: |
| 第一轮 | 84.27、55.20、47.16、304.60 | 227.15 ms | 16.61 ms |
| 第二轮 | 328.69、45.52、276.07、51.39 | 275.13 ms | 18.40 ms |

- 第一轮第四个窗口最慢。从计划发流到平台接收的 P95 为 174.79 ms，收件后到完成为 81.99 ms。同期一次采样中有 5 个会话等待 WAL 写锁。相邻采样差值显示，批量收件事务提交耗时最高约 5.06 ms，Kafka 消息年龄最高约 26.69 ms，均为区间平均值。两个 Worker 启动时遇到 TDengine 正在建库，在发流前已恢复。
- 第二轮首个窗口最慢。上述两段 P95 分别为 141.91 ms 和 164.46 ms。首个有流量的采样区间只有 1,674 条准入记录，Kafka 消息年龄和 TDengine 写入耗时均值分别为 112.83 ms、36.62 ms。第二个发流窗口内的大部分采样已回落到约 11 ms、2 ms。各段 P95 不能相加。
- 两轮分别有 299,898 和 299,861 条遥测命中批处理，均未观察到批量回退、延期补写或 Worker 连接池等待。接入副本的连接池等待次数分别为 1 和 14，累计约 1.2 ms 和 323.4 ms。两轮峰值出现在不同阶段，单机采样不足以确定唯一根因或推断长时间稳定性。

排查时对相邻采样的 `iot_pipeline_duration_seconds_sum` 与 `_count` 分别取差值再相除。`telemetry_admission` 覆盖接入准入，`mqtt_batch_commit` 包括整批事务，`mqtt_batch_tx_commit` 仅测提交确认，包含网络往返。结合 `postgres_io` 中的 WAL 同步次数和耗时、容器 CPU 和 I/O 压力，再对照 `telemetry_kafka_age`（含本地排队）、`tdengine_write` 和 `telemetry_complete`。

### TDengine 补偿批量写入

6.26 使用隔离的 PostgreSQL 和 TDengine，按每组 128 条记录对照逐条和批量处理。每组来自同一设备、同一毫秒，每条包含一个数值测点和不同的消息 ID。两种方式各预热一组，再交替测量五组。每组结束后核对 TDengine 消息、测点及 PostgreSQL 已完成记录数。

| 处理方式 | 每组写入调用 | 每组确认调用 | 每组耗时中位数 |
| --- | ---: | ---: | ---: |
| 逐条处理 | 128 | 128 | 172.29 ms |
| 批量处理 | 1 | 1 | 5.15 ms |

计时从数据库领取完成后开始，到写入完成标记落库结束。结果只覆盖小载荷、无故障的补偿路径。大载荷或多测点会拆成多个批次，永久拒绝还会触发二分重试。

### 复跑本次测试

按[全链路压测](#全链路压测)准备环境和镜像。两组负载分开运行。长测前检查连接、对账、重连和磁盘余量，再把第一组的 `-mixed=120s` 改为 `-mixed=24h`。

```sh
CAPACITY_RESERVED_CPUS=2 CAPACITY_PARTITIONS=6 CAPACITY_WORKERS=2 \
  CAPACITY_INGESTORS=2 CAPACITY_INGESTOR_POOL=10 CAPACITY_MQUEUE=8192 CAPACITY_MAILBOX=4096 \
  scripts/test-capacity.sh -devices=10000 -mixed=120s -telemetry=167 \
  -commands=20 -api=1 -api-interval=10ms -soak -reconnect
```

```sh
CAPACITY_RESERVED_CPUS=2 CAPACITY_PARTITIONS=6 CAPACITY_WORKERS=3 \
  CAPACITY_INGESTORS=3 CAPACITY_INGESTOR_POOL=4 CAPACITY_MQUEUE=8192 CAPACITY_MAILBOX=4096 CAPACITY_INFLIGHT=32 \
  scripts/test-capacity.sh -devices=10000 -mixed=120s -continuous -telemetry=2500 \
  -commands=1 -api=1 -api-interval=1s -soak
```

## 测试方式

根据要回答的问题选择测试。两组测试请分开运行，避免数据库造数和设备模拟器争用 CPU、内存及磁盘。

| 要回答的问题 | 测试入口 | 主要看什么 |
| --- | --- | --- |
| 设备上报后多久能查到测点？命令多久收到回执？ | [全链路压测](#全链路压测) | 目标速率、完成延迟、积压、重连在线数 |
| 数据量增加后，总览和历史查询会不会拖慢写入？ | [PostgreSQL 混合负载](#postgresql-混合负载) | 写入、总览、曲线、CSV 和预测取数的 P95，表和索引增长 |

**连接数和上报速率要分开设定。** 例如 10,000 台设备每 100 秒上报一次，平均为 100 条/秒。若每台每 10 秒上报一次，目标就变为 1,000 条/秒。本次万设备实测按固定速率轮流发送，未模拟整点集中上报。

## 全链路压测

从仓库根目录运行。准备 Docker、Docker Compose、Make、[项目指定的 Go 工具链](../go.mod)、Node.js 26 和 [pnpm](../web/package.json)。无需预先部署 Kubernetes。已有当前代码构建的本地镜像时，可设置 `APP_IMAGE` 跳过构建。

### 先跑小规模测试

```sh
make image
scripts/test-capacity.sh -devices=100 -seconds=10 -sweep -reconnect
```

[压测脚本](../scripts/test-capacity.sh)为每次运行创建独立的 Compose 项目和数据库，启动四个业务服务及依赖，退出时删除本次容器、网络和数据卷。构建的应用镜像会保留。脚本检测到容器内存使用率达到 90% 或工作目录所在磁盘可用空间不足 15 GiB 时会尝试停止造流。PostgreSQL 和 Kafka 在 cgroup v2 下按容器用量扣除可回收的干净文件缓存计算，保留共享缓冲、脏页和内核开销。无法读取时沿用 Docker 内存百分比。Worker 异常退出最多自动重启三次，发生重启时整轮判为失败。

压测环境的 `CAPACITY_INFLIGHT` 设置 EMQX 每个连接可同时等待确认的 QoS 1/2 消息数，默认 32。提高它会增加在途消息占用的内存。对照时保持发流速率、副本数、数据库连接数和队列上限一致。

`CAPACITY_MQUEUE` 控制 EMQX 会话等待队列，默认 8,192。另一个独立限制 `CAPACITY_MAILBOX` 控制连接进程邮箱，默认 4,096，设为 1,000 可对照原始设置。脚本结束时检查保留的 Broker 日志，若发现邮箱溢出关闭或会话队列丢弃就判为失败。`mailbox_shutdown_logs` 和 `queue_full_logs` 统计日志行，精确缺失数以消息 ID 对账为准。生产部署需按实际内存预算另行配置。

为测量稳态性能，脚本会等待遥测和命令两个 Kafka 消费组均进入 `Stable`，并核对成员数量与 Worker 副本数一致。冷启动恢复应单独验证。

生成器在 PostgreSQL 预置五个租户的设备身份，每台模拟设备都通过 EMQX 认证并订阅命令。压测不计注册耗时。`-sweep` 在正式加压前让每台设备上报一次并逐条核验，速率上限为 100 条/秒。`-reconnect` 在最后断开全部设备，最多并发重连 32 台。模拟设备使用 23 秒 MQTT Keep Alive，订阅命令必须获得 QoS 1。若重连过程中已有订阅成功的会话断开，脚本先输出 `reconnect first_pass` 和缺失数，再单独补连这些设备一次，计入重连总耗时。连接或订阅失败、补连后仍缺设备、业务造流期间掉线均会使测试失败。

### 找到开始积压的负载

```sh
CAPACITY_PARTITIONS=6 CAPACITY_WORKERS=2 scripts/test-capacity.sh \
  -devices=1000 -seconds=10 -telemetry=500 -commands=200 -api=50
```

默认依次测试遥测、命令和设备状态查询。每类负载逐档增加到指定上限，设为 0 可跳过该类。上例遥测依次为每秒 50、100、250、500 条，命令依次为每秒 10、50、100、200 条。预热单独计数。

比较 Worker 副本数时，固定镜像、机器资源、负载和 Kafka 分区数，只调整 `CAPACITY_WORKERS`。接入副本用 `CAPACITY_INGESTORS` 调整。三个参数均默认为 1。副本数为 1 至 6，分区数为 1 至 12，Worker 副本数不能超过分区数。可设 `CAPACITY_INGESTOR_POOL` 对比每个接入副本的数据库连接上限（1 至 10，默认 10）。观察相同负载下的完成延迟和积压消退时间。

### 复跑万设备混合负载

```sh
CAPACITY_PARTITIONS=6 CAPACITY_WORKERS=2 scripts/test-capacity.sh \
  -devices=10000 -mixed=60s -telemetry=100 -commands=20 -api=1 -reconnect
```

| 参数 | 单位与范围 | 默认值 |
| --- | --- | --- |
| `-devices` | 同时在线的 MQTT 客户端数，1–10,000 | 100 |
| `-telemetry` | 全部设备合计上报条数/秒，0–10,000 | 100 |
| `-commands` | 全部设备合计命令提交数/秒，0–1,000 | 10 |
| `-api` | 并发循环查询设备状态的客户端数，0–1,000 | 50 |
| `-api-interval` | 混合模式下每个客户端两次状态请求之间的最小间隔 | 0，不限速 |
| `-seconds` | 阶梯模式每档秒数，1–60 | 10 |
| `-mixed` | 三种负载同时运行的计划时长，10 秒至 24 小时，取整秒 | 0，阶梯模式 |

混合模式要求三种负载均大于 0。每个窗口计划发送最多 30 秒，默认核验完成后再开下一窗口。上例计划发送 6,000 条遥测和 1,200 条命令，状态查询次数取决于接口响应速度。需要每台设备至少上报一次时，另加 `-sweep`。

加 `-continuous` 可按固定起点连续发流，上一窗口对账时下一窗口仍按计划开始。最多两个窗口同时在途，若前一个窗口在下一轮 30 秒内仍无法完成核验，测试失败。长时间中断的恢复演练可使用默认逐窗模式配合 `-soak`，避免混用两种模式的吞吐数据。

延长测试可将 `-mixed` 改为 `5m`、`1h` 或 `24h`。同时记录 `active_s` 和 `wall_s`，前者累计计划发送时间，后者还包含窗口间的核验时间。建连和重连单独计时。压测容器日志轮转，每个容器最多保留两个 10 MiB 日志文件。长测前单独核算数据库、消息队列与宿主机输出日志的增长量。

[24 小时长测命令](#复跑本次测试)使用的隔离库设有 3 GiB 容器内存上限、1 GiB 共享缓冲、4 GiB 的 `max_wal_size`、15 分钟检查点超时和 WAL 压缩。压测 Kafka 默认保留 2 小时日志，分段上限为 32 MiB 或 30 分钟，主题单独设置的保留期优先。

`-soak` 只适用于混合模式。窗口 P95 超标、网关重试耗尽或任务推迟到窗口结束后才开始（`late_starts`）时，记录 `budget_violation`，继续测量，最终判为失败。调度最多额外等待 5 秒，发送量不足、没有可核验的数据、设备断开或数据核验失败仍会提前停止。若数据库时间早于发送或收件时间，使用发起至查到结果的单调时钟耗时作为保守上界，记录 `clock_upper_bounds`。单窗口核验最多等待 4 分钟，覆盖后台补偿等待期。状态查询和带幂等键的命令在 HTTP 502、503、504、超时或连接提前关闭时最多额外请求两次，复用原命令键，从首次计划发送起计时。核对 `http_retries` 与每次 `http_retry` 日志。重试成功也要检查上游故障。

长测中，命令请求耗尽重试，或收到成功状态码但正文截断、无法解析或缺少命令 ID 时，按原租户、设备和幂等键只读核对。收到成功状态码后不会为补齐正文再次下发。已查到的命令（`found_by_key`）继续核验回执，未查到的记作 `unresolved`，仍可能稍后提交。两者均计入 `command_response_failures`，不计入接口成功数 `accepted`。

### 判断结果

按以下顺序检查输出。即使最后出现 `verified`，阶梯测试也可能提前停止升档。

1. **核对发送量。** 比较 `attempted`、`accepted` 与目标速率乘以窗口秒数。MQTT 发布成功后，脚本还会按租户、设备和消息 ID 核对 PostgreSQL 完成标记及 TDengine 中的 `soc=50` 测点。命令按 ID 核对数据库中的 `acked` 状态。
2. **核对延迟。** 读取每个窗口的 `p50_ms`、`p95_ms` 和 `p99_ms`。遥测从计划发送时间计到 Worker 写完 TDengine、完成标记在 PostgreSQL 提交。命令从计划提交时间计到成功回执入库。状态查询计到客户端读完并核对响应。具体计算见[测量实现](../scripts/loadtest/measure.go)。
3. **检查是否提前停止。** 未达到目标速率或数据核验失败时，程序报错退出。遥测或命令完成 P95 超过 2 秒、状态查询 P95 超过 1 秒时，阶梯模式停止当前类别升档，混合模式默认报错退出。这些阈值用于控制测试负载，生产目标需另行确定。
4. **核对结果完整性。** 检查 `errors`、`ack_errors`、`duplicate_deliveries` 和 `verified online`。启用重连后，查看 `reconnect` 后的 `connections` 行，比较 `target` 与 `online`。生成器用独占连接上的 PostgreSQL 临时表记录整轮收到的命令 ID，跨窗口和重连阶段也能识别重复。重复下发、待核对 ID 超过 15 万条或临时表写入失败均使测试失败。长测需为该表和唯一索引预留磁盘。每条命令携带独立幂等键，`command_transport_retries` 记录 HTTP 传输层重新取连接的次数。每个窗口的 `max_schedule_lag_ms` 是生成器最大发送延迟，完成延迟包含调度等待时间。

| 现象 | 优先检查 |
| --- | --- |
| 发送量低于目标 | 查看 `stats` 里的生成器、Broker 和业务容器资源占用，排除压测机饱和 |
| 收件快，完成慢 | 对比 `ingress_p95_ms` 和遥测完成 P95，查看 `iot_kafka_consumer_lag`、`iot_backlog_records` 及 `iot_backlog_oldest_seconds` |
| 命令创建快，回执慢 | 对比 `created_p95_ms` 和命令完成 P95，检查命令消费积压、MQTT 连接及 `ack_errors` |

查看积压前，确认 `iot_kafka_lag_sample_up` 和 `iot_backlog_sample_up` 为 1。指标采集失败时无法据此判断积压是否清空。

### 排查延迟尖峰

`breakdown` 按窗口输出计划发起到实际发起（`schedule_p95_ms`）、实际发起到完成（`send_to_commit_p95_ms`）、平台收件或创建命令到完成（`after_ingress_p95_ms`）。最后一项仅含时钟顺序正常的 `ordered_count` 个样本。各阶段分别计算分位数，不能直接相加。

定位命令延迟时，先检查管理网关的 `iot_pipeline_duration_seconds_count`。按相邻采样点的增量统计每一次创建命令的 RPC 尝试，重试会再次计数。以下阶段使用同一组指标。

| 阶段 | 含义 |
| --- | --- |
| `command_create_rpc` | Core 成功返回 |
| `command_create_circuit_open` | 网关本地熔断，调用没有发往 Core |
| `command_create_timeout` | RPC 超过期限，需按幂等键核对结果 |
| `command_create_unavailable` | 调用返回不可用，需检查连接和 Core 依赖 |
| `command_create_error` | 其他错误，包括参数校验和业务冲突 |

若容器提供 cgroup v2 压力统计，PostgreSQL 与 Kafka 的内存采样行还会输出 `cpu_some_us` 和 `io_some_us`。它们是至少一个任务因等待 CPU 或 I/O 而停顿的累计微秒数。用相邻增量除以实际采样间隔（微秒）得到该时段的停顿比例。容器重启后重新取基线，缺少字段表示采不到。结合 WAL 同步次数和耗时的增量、连接池等待及发流延迟判断多个服务是否同时变慢。

结合 `snapshot` 时间、容器 CPU 和内存、`postgres_io` 的 WAL 增量、检查点写入与同步耗时增量、活跃连接等待事件和 Kafka Lag 对齐异常窗口。脚本采集 `iot_pipeline_duration_seconds` 的累计和及次数，按服务与阶段做差可得区间平均值。接入服务记录收件及发布耗时，Worker 记录 Kafka 消息年龄、收件查询、TDengine 写入、完成标记、命令准入、MQTT 发布与回执入库。消息年龄包含本机队列等待，跨主机分析需先核对时钟。

对照每个副本连接池的占用数和上限。将 `go_sql_wait_duration_seconds_total` 增量除以 `go_sql_wait_count_total` 增量，可估算每次排队获取数据库连接的平均等待时间。末尾的 `final_metrics` 补采发流结束时的计数。连接池统计覆盖该进程内的全部数据库操作，不能直接当成单条遥测的 P95。

`postgres_io` 的 `receipt_seq_scans` 和 `receipt_seq_rows` 分别统计 `telemetry_receipts` 的顺序扫描次数和累计读取行数。新库启动后重点观察这两个计数的增量。如果收件表增长时反复整表扫描，检查批量查重和回执查询是否按租户、设备和消息 ID 使用主键。

压测库开启 `track_wal_io_timing`。对相邻两次 `postgres_io` 采样，用 `wal_sync_ms` 增量除以 `wal_sync` 增量，得到区间内每次 WAL 同步的平均毫秒数。写入耗时同理，使用 `wal_write_ms` 和 `wal_write`。计数没有增长或重置时跳过该区间。对照 Worker 的 `telemetry_complete` 和 Kafka 消息年龄，区分数据库等待与消费积压。`telemetry_receipt`、`tdengine_write`、`telemetry_complete` 都按操作计时。一次操作可能包含多条遥测。Grafana 的 `iot_tdengine_write_total{result="ok"}` 按成功写入的遥测条数计数，重试可能重复写入。用生成器逐条核验结果统计完成量。

`wal_unflushed_bytes` 是采样时 WAL 插入位置和持久化位置的字节差。`wal_buffers_full` 和 `wal_fpi` 是累计值，分别记录 WAL 缓冲区写满次数和整页镜像数量。如果未刷盘字节持续上升，同时出现 `LWLock/WALWrite` 或 `IO/WALSync` 等待，对照宿主机存储延迟和检查点时间。瞬时值为零也可能漏掉两次采样之间的阻塞。

Worker 的 Kafka 消费按分区顺序处理，每个消费循环最多并行处理 6 个分区，排队和在途消息共享 8 MiB 预算。预算耗尽时会暂停继续拉取。TDengine 已写入、PostgreSQL 完成标记未确认的遥测，计入 `iot_device_worker_total{kind="telemetry",result="mark_error"}`，不计入 `ok`。结合待写行数和最老记录年龄检查后续补偿。

单机对照可设 `CAPACITY_RESERVED_CPUS=2`，将 Docker 的最后两个虚拟 CPU 分配给生成器，本轮平台服务及依赖使用其余 CPU。脚本会打印两组 CPU 范围。默认不绑核。保留至少一个平台 CPU，避免同时运行其他负载。

混合压测可指定 `CAPACITY_TRACE_DIR` 为一个尚不存在的本地目录。前 3 个异常窗口分别保存一份生成器的 Go 运行时跟踪，目标回看 45 秒，环形缓冲目标上限 64 MiB。用 `go tool trace` 查看调度和 GC，分析后删除目录。记录跟踪会增加开销，正式对照需保持设置一致。单机各容器共享宿主资源，确认生产容量仍需从独立机器向隔离环境发流。

## 命令写入基准

使用空闲的独立 PostgreSQL 19 实例。下列基准按顺序执行命令创建、派发领取、发布确认、投递领取、下发确认和设备回执入库，包含审计事件。它直接调用数据库接口，跳过网络消息投递。每轮使用独立 schema，结束后删除。

```sh
: "${IOT_POSTGRES_TEST_DSN:?请先设置独立 PostgreSQL 测试库的连接串}"
go test ./internal/pipeline -run '^$' -bench '^BenchmarkCommandLifecycle$' -benchtime=1000x -count=2
```

`wal-B/op` 用测试前后的 WAL 插入位置差除以完成命令数。该指标包含整个 PostgreSQL 实例的写入，比较时应保持检查点配置、数据分布和请求数量一致。客户端实际延迟见全链路压测。

## PostgreSQL 混合负载

准备独立的 PostgreSQL 19 测试库，账号需有创建 schema 的权限。将测试库的 PostgreSQL 连接 URL 导出为环境变量 `IOT_POSTGRES_TEST_DSN`。基准会创建单独的 schema，正常结束时自动删除。未设置时 Go 会跳过基准。请勿使用生产库。

```sh
: "${IOT_POSTGRES_TEST_DSN:?请先设置独立 PostgreSQL 测试库的连接串}"
go test ./internal/console -run '^$' -bench '^BenchmarkFleetMixedLoad$' \
  -benchtime=30x -count=1 -timeout=90m -v -args -fleet-devices=50
```

[基准程序](../internal/console/fleet_capacity_benchmark_test.go)按每台每分钟一条生成 30 天数据。每轮并发查询 24 小时租户总览、31 天设备曲线、CSV 和预测历史，另一路每 10 毫秒尝试写入一条，并从独立连接检查可见性。这里测的是 **PostgreSQL 历史查询回退路径**，未接入 TDengine 读取器，也不经过 MQTT 或 Kafka。

调整 `-fleet-devices` 可改变造数规模，每台设备对应 43,200 条初始记录。大规模测试前为表、索引、WAL 和临时文件预留空间，按需延长 `-timeout`。记录实际写入量 `samples-written`、写入可见延迟 `visible-p95-ms`、表增长 `table-growth-B` 和索引增长 `index-growth-B`。
