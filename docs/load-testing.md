# 压测指南

[项目首页](../README.zh-CN.md) · [本地开发与部署](local-development.zh-CN.md) · [生产部署](production-deployment.zh-CN.md)

## 最新实测结果

每个场景只保留最近一组已结束的实测。结果仅适用于表中列出的版本和负载。24 小时测试提前中止，当前版本尚无完整长稳验收结果。

| 场景 | 实测版本 | 严格验收 |
| --- | --- | --- |
| 万设备混合负载与多租户归档并发 | 6.39 | 4 / 4 个窗口通过，归档对账通过 |
| 归档与写入并发 | 6.50 | 三轮写入和归档均达标，仍有短时排队 |
| 命令 WAL 写入量 | 6.58 | 两种回执各完成两轮数据库基准，未覆盖网络投递 |
| 万设备混合负载，Kafka 健康检查对照 | 6.63 | 当前配置 4 / 4 个窗口通过，10,000 台设备首次重连全部成功。对照组 3 / 4 个窗口通过 |
| 万设备每秒 2,500 条遥测，两轮各 120 秒 | 6.29 | 8 / 8 个窗口通过 |
| TDengine 补偿批量写入 | 6.26 | 单项基准，未覆盖全链路 |
| 万设备混合负载 24 小时 | 6.61 | 前 198 个窗口有 18 个超标，第 199 个窗口因断连和 ACK 错误提前退出，未通过 |

每轮设备压测从空库启动，使用持久卷和 6 个 Kafka 分区。平台与发流器分别分配 CPU，共享内存和磁盘。每 30 秒计算一次 P95，表中列出各项延迟的最慢窗口值。

### 万设备混合负载与多租户归档并发

在[复跑命令](#复跑本次测试)的第一组混合负载前加 `CAPACITY_ARCHIVE=1`，去掉 `-reconnect`。该模式至少运行 120 秒。三个租户各预置 30,000 条已完成时序写入、收件已满 40 天的原文，每条包含 8 KiB 高度可压缩的重复数据。每 4 秒领取一批，24 批上传并回读验证。归档目录和保留回执均为 90,000 条，到期原文剩余 0 条。

| 业务 | 120 秒核验数量 | 最慢窗口 P95 |
| --- | ---: | ---: |
| 遥测完成 | 20,040 | 81.05 ms |
| 命令回执 | 2,400 | 67.34 ms |
| 状态查询 | 10,996 | 4.80 ms |

四个窗口累计查询了 2,649、5,399、8,181、10,000 台不同设备。未检测到迟发、重复投递、回执错误、HTTP 重试、EMQX 邮箱溢出或队列丢弃。这里测试的是归档与在线业务并发，对象存储在本地，未模拟跨区域传输。

### 归档与写入并发

两路写入共用一个发流计划，每 100 毫秒安排 250 条，目标每秒 2,500 条。每组从空库预置 200,000 条到期原文，单条附加独立生成的 8 KiB 伪随机 Base64 文本。使用 PostgreSQL 19、[容量测试配置](../deploy/e2e/capacity.yml)和本地 S3 兼容存储。完成 50 批归档后停止发流，等已开始的写入完成再计算速率。

PostgreSQL 容器内存上限 3 GiB，`shared_buffers=2GB`、`max_wal_size=8GB`、`wal_init_zero=off`，使用 LZ4 压缩原文。保留同步提交、`fsync` 和整页写保护。对象存储使用磁盘卷，内存上限 512 MiB，Go 运行时软限制 256 MiB。关闭归档节流，开启 `ARCHIVE_REQUIRE_RATE=1`。**三轮独立冷启动均通过数据对账及速率检查。**

| 轮次 | 新写入条数 | 写入条/秒 | 归档条/秒 | 单批写入 P95 | 最大调度滞后 | WAL MiB/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 104,250 | 2,502.60 | 4,754.40 | 179.9 ms | 194.8 ms | 26.52 |
| 2 | 109,000 | 2,502.10 | 4,546.29 | 169.2 ms | 224.4 ms | 26.37 |
| 3 | 108,000 | 2,503.71 | 4,591.33 | 159.8 ms | 141.6 ms | 26.42 |

每轮回读校验并归档 198,052 条，到期原文剩余 1,948 条，预读命中 49 / 50 批。压缩后每条约 6,420 字节。计时约 42 至 44 秒，发流按批启动，最后一批完整计数，速率可略高于目标。三轮分别有 102、82、83 个写入批次耗时超过 100 毫秒。平均速率达标仍有瞬时积压。

| 轮次 | 前台读取 | 内存压缩和哈希 | 对象上传与回读校验 | 数据库收尾 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 13.84 ms | 64.39 ms | 597.2 ms | 156.0 ms |
| 2 | 11.69 ms | 64.80 ms | 634.8 ms | 158.9 ms |
| 3 | 19.99 ms | 61.62 ms | 617.1 ms | 163.0 ms |

以上为单批平均耗时。每批压缩数据直接从内存上传，省去每轮约 1.27 GB 的本地临时文件写入。三轮计时期间均未触发新的检查点请求。

单独将 `CAPACITY_MAX_WAL_SIZE` 调回 `4GB` 复跑一轮。计时期间出现两次检查点请求，整页镜像累计约 1,054 MiB，WAL 生成速率为 44.85 MiB/s。写入 2,502.10 条/秒，归档 3,212.61 条/秒，单批写入 P95 为 223.8 ms，最大调度滞后为 401.3 ms。该轮也通过速率检查。短测仅覆盖一次检查点压力场景，未验证连续多轮检查点下的稳定性。

单条附加的 8 KiB 文本在目标负载下就需要约 19.53 MiB/s 的原文处理能力，限速时还要为 JSONL 元数据与积压恢复留出余量。

基准直接写入 PostgreSQL，计时不含预置数据，也不经过 MQTT 和 Worker。默认从空库和空对象存储开始，仅绑定本机随机端口，退出后清理本轮容器、网络和数据卷。显式设置 `IOT_POSTGRES_TEST_DSN` 时复用指定的隔离 PostgreSQL 19 实例，仅清理测试 schema，数据库参数由调用方管理。

```bash
ARCHIVE_WORKLOAD=mixed ARCHIVE_BATCHES=50 ARCHIVE_WRITERS=2 ARCHIVE_REQUIRE_RATE=1 bash scripts/tests/storage.sh --benchmark-archive
```

- `CAPACITY_SHARED_BUFFERS`、`CAPACITY_MAX_WAL_SIZE`、`CAPACITY_WAL_INIT_ZERO` 可分别覆盖压测库设置。不同负载的默认值见下文。生产环境先核算连接、内存和磁盘余量，再用实际工作集和存储做对照。[PostgreSQL WAL 参数说明](https://www.postgresql.org/docs/19/runtime-config-wal.html)介绍了日志段初始化和检查点设置。
- `requested-checkpoints` 统计请求的检查点数量，`WAL-FPI-MiB` 统计整页镜像。比较 `WAL-init-ms`、`WAL-write-ms`、`WAL-sync-ms` 可区分新段初始化、普通写入和同步。这些是整个实例的累计统计差值，存在刷新延迟。两条 `host_swap` 的计数差值包含预置期和同期其他进程的换页量。
- `read-ms/batch`、`encode-ms/batch`、`object-ms/batch`、`finalize-ms/batch` 分别统计前台读取、内存压缩与哈希计算、对象上传与校验、数据库收尾事务的每批平均耗时。`prefetched` 是实际使用预读结果的批次数。前台读取包括等待预读结束的时间，和上传或提交重叠的部分只统计一次。速率验收失败时，诊断信息中的四项耗时为整轮累计值。
- `ARCHIVE_MIB_PER_SECOND` 与 Helm 的 `archive.mibPerSecond` 使用相同的未压缩 JSONL 计量方式。0 关闭节流，正整数控制批间节奏。`paced-s` 记录累计等待秒数。
- `ARCHIVE_WRITERS` 默认为 1，可取 1 至 4。它只影响基准写入并发，不改变应用连接池。输出的 `p95-insert-ms` 包含载荷生成和提交，`over-interval` 是超过 100 毫秒的批次数，`max-lag-ms` 是实际开始写入与计划时刻的最大差值。
- 默认检查数据对账。对 `write` 或 `mixed` 额外设置 `ARCHIVE_REQUIRE_RATE=1` 后，正式轮平均写入速率低于每秒 2,500 条时返回非零退出码，按未舍入的数值判定。混合负载还要求归档条数不少于新写入条数。两项均通过后仍要检查瞬时滞后。
- `ARCHIVE_WORKLOAD=archive` 只运行归档。不指定负载时依次运行单测点和 8 KiB 并发组。`ARCHIVE_BATCHES` 默认 10，范围 1 至 100。设置 `ARCHIVE_TMPFS=1` 时对象存储使用 2 GiB 临时内存盘，最多 32 批。

### 万设备混合负载

2 个接入副本各允许 10 条 PostgreSQL 连接，搭配 2 个 Worker。每秒计划发送 167 条遥测和 20 条命令，1 个客户端每隔至少 10 毫秒查询一次设备状态。每个窗口完成对账后再进入下一窗口，计划累计发流 120 秒。

两组均使用 6.63 的同一应用镜像，从空库启动并计入首窗。压测库设置 `commit_delay=3000` 微秒、`commit_siblings=1`、`wal_init_zero=off`，同步提交、`fsync` 和整页写保护保持开启。两组仅改变压测环境中 Kafka 的周期性健康检查方式。当前脚本每分钟用 [Go 探针](../scripts/loadtest/kafkaprobe/main.go)检查 Broker、控制器、主题错误和分区主节点，启动时仍单独核对消费组是否稳定。

| Kafka 健康检查 | 达标窗口 | 遥测核验 | 命令核验 | 状态查询 | 最慢遥测 P95 | 最慢命令 P95 | 最慢查询 P95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 对照组，每次启动 JVM | 3 / 4 | 20,040 | 2,400 | 9,720 | 1,683.02 ms | 2,287.07 ms | 7.61 ms |
| 当前配置，Go 查询元数据 | 4 / 4 | 20,040 | 2,400 | 10,938 | 408.48 ms | 532.80 ms | 4.02 ms |

两组各有 10,000 台设备首次重连成功，分别用时 106.03 秒和 103.50 秒。均未检测到 MQTT 异常断连、ACK 错误或重试、重复投递、HTTP 重试、Worker 重启、EMQX 邮箱溢出或队列丢弃。

- 对照组第三窗有 7 条遥测和 5 条命令迟发，命令 P95 超过 2 秒。同期发流器晚唤醒 1,007.28 ms，一次 Kafka 健康检查耗时 4.76 秒。状态查询覆盖 9,720 台设备。
- 当前配置没有迟发，状态查询覆盖全部设备。连续五次健康检查耗时约 34 至 256 ms。

发流期间采样的 WAL 同步平均耗时分别为 1.126 ms 和 0.627 ms，系统换出量约为 6.3 GiB 和 3.2 GiB。两轮资源压力有差异，无法单独归因于健康检查。短测通过只适用于本次负载，24 小时稳定性仍待复测。

### 万设备混合负载 24 小时

6.61 使用与混合短测相同的发流速率和副本数，压测库设置 `commit_delay=3000` 微秒、`wal_init_zero=off`。10,000 台设备全部连接后，计划运行 2,880 个窗口。实际累计发流 1 小时 39 分 30 秒，第 199 个窗口出现 MQTT 心跳超时、连接断开和 1 次 ACK 错误，程序提前退出，未执行最终重连检查。

| 业务 | 有统计结果的窗口数 | 累计数量 | 最慢窗口 P95 |
| --- | ---: | ---: | ---: |
| 遥测完成 | 199 | 996,990 | 15,177.54 ms |
| 命令回执 | 198 | 118,800 | 7,507.73 ms |
| 状态查询 | 199 | 533,626 | 44.60 ms |

前 198 个窗口中有 18 个超标，其中 15 个涉及遥测，8 个涉及命令，部分窗口两项都超标。第 199 个窗口的 5,010 条遥测全部通过核验，600 条命令中有 599 条在对账超时前通过核验，表中命令统计不含该窗口。停测时数据库共有 119,400 条命令，其中 119,399 条为 `acked`，1 条为 `sent`。状态查询覆盖全部设备。未检测到重复投递、EMQX 邮箱溢出或队列丢弃。

WAL 同步平均耗时为 0.604 ms。首次记录 MQTT 断连前，单个采样区间的 WAL 同步均值达到 56.556 ms，同期约有 2 GiB 内存换入和 2 GiB 换出。采样还记录到 9 个数据库会话同时等待 WAL 写入。现有数据不足以确定断连的唯一原因。

### 命令 WAL 写入量

6.58 在独立 PostgreSQL 19 实例上运行[命令写入基准](#命令写入基准)，每种回执各跑两轮，每轮按顺序完成 1,000 条命令。表中数值是每轮的 WAL 插入位置差除以命令数，包含命令创建、派发、投递、执行结果和审计写入。

| 成功回执载荷 | 第一轮每条命令的 WAL 字节数 | 第二轮每条命令的 WAL 字节数 |
| --- | ---: | ---: |
| 空对象 | 4,846 | 4,846 |
| 8 KiB JSON，使用固定种子生成 | 13,816 | 13,816 |

完整结果保存在 `commands.result`，回执表和事件表保存摘要。该基准未测量网络消息投递或数据库阻塞时的成功率。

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

按[全链路压测](#全链路压测)准备环境和镜像。两组负载分开运行。第一组复跑混合负载短测。用 `CAPACITY_COMMIT_DELAY_US=0` 关闭额外的组提交等待，另设 `CAPACITY_WAL_INIT_ZERO=on` 可复跑压测库默认配置。长测前检查连接、对账、重连和磁盘余量，再把第一组的 `-mixed=120s` 改为 `-mixed=24h`。

```sh
CAPACITY_COMMIT_DELAY_US=3000 CAPACITY_WAL_INIT_ZERO=off CAPACITY_RESERVED_CPUS=2 \
  CAPACITY_PARTITIONS=6 CAPACITY_WORKERS=2 \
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

遇到 `not Authorized` 时，先按设备和时间核对 EMQX 日志。`auth_http_timeout_logs` 统计 HTTP 鉴权请求超时，`authentication_failure_logs` 统计鉴权失败。同一请求可能产生两类日志，不能相加推算失败设备数。

为测量稳态性能，脚本会等待遥测和命令两个 Kafka 消费组均进入 `Stable`，并核对成员数量与 Worker 副本数一致。冷启动恢复应单独验证。

生成器在 PostgreSQL 预置五个租户的设备身份，每台模拟设备都通过 EMQX 认证。压测不计注册耗时。模拟设备使用 23 秒 MQTT Keep Alive，命令和业务回执两个主题都必须获得 QoS 1 订阅。用 `-sweep` 可在正式加压前让每台设备上报一次并逐条核验，速率上限为每秒 100 条。

模拟设备收到命令后，在本轮进程的内存中保留执行结果，直到收到同一设备、同一命令的 `ack-receipt`。Broker 的 PUBACK 只确认传输。每轮发送结束后等待 5 秒，未收到业务回执时最多补发两次原结果。断线时仅为待补发结果恢复会话，最多并发建连 8 台。同设备共享一次重连。补发不会重新执行命令，也不冲销断线和 ACK 错误。待回执结果上限为 10,000 条，超限、补发耗尽、发布失败或意外断线均使测试失败。

`-reconnect` 在最后等待在途回执处理完毕，再主动断开全部设备，最多并发重连 32 台。若重连过程中已有订阅成功的会话断开，脚本输出 `reconnect first_pass` 和缺失数，补连这些设备一次并计入总耗时。即使在线数恢复，意外断线仍计入 `connection_losses`。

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

[混合负载命令](#复跑本次测试)使用的隔离库设有 3 GiB 容器内存上限、1 GiB 共享缓冲、4 GiB 的 `max_wal_size`、15 分钟检查点超时和 WAL 压缩。压测脚本默认使用 `wal_init_zero=on`，示例显式设为 `off`。压测 Kafka 默认保留 2 小时日志，分段上限为 32 MiB 或 30 分钟，主题单独设置的保留期优先。

`-soak` 只适用于混合模式。窗口 P95 超标、网关重试耗尽或任务推迟到窗口结束后才开始（`late_starts`）时，记录 `budget_violation`，继续测量，最终判为失败。调度最多额外等待 5 秒，发送量不足、没有可核验的数据、设备断开或数据核验失败仍会提前停止。若数据库时间早于发送或收件时间，使用发起至查到结果的单调时钟耗时作为保守上界，记录 `clock_upper_bounds`。单窗口核验最多等待 4 分钟，覆盖后台补偿等待期。状态查询和带幂等键的命令在 HTTP 502、503、504，或收到响应头前出现可重试的网络错误时，最多额外请求两次。命令始终复用同一个键。收到成功状态后须完整读取至响应结束，并校验不超过 1 MiB 的单份 JSON。即使已读到完整 JSON，传输中途断开仍算失败。状态 GET 读取正文时出现可重试的传输错误也可重试，总次数上限不变。核对 `http_retries` 与每次 `http_retry` 日志。重试成功也要检查上游故障。

长测中，命令请求耗尽重试，或收到成功状态码但正文截断、无法解析或缺少命令 ID 时，按原租户、设备和幂等键只读核对。收到成功状态码后不会为补齐正文再次下发。已查到的命令（`found_by_key`）继续核验回执，未查到的记作 `unresolved`，仍可能稍后提交。两者均计入 `command_response_failures`，不计入接口成功数 `accepted`。

### 判断结果

按以下顺序检查输出。即使最后出现 `verified`，阶梯测试也可能提前停止升档。

1. **核对发送量。** 比较 `attempted`、`accepted` 与目标速率乘以窗口秒数。MQTT 发布成功后，脚本还会按租户、设备和消息 ID 核对 PostgreSQL 完成标记及 TDengine 中的 `soc=50` 测点。命令按 ID 核对数据库中的 `acked` 状态。
2. **核对延迟。** 读取每个窗口的 `p50_ms`、`p95_ms` 和 `p99_ms`。遥测从计划发送时间计到 Worker 写完 TDengine、完成标记在 PostgreSQL 提交。命令从计划提交时间计到成功回执入库。状态查询计到客户端读完并核对响应。具体计算见[测量实现](../scripts/loadtest/verification.go)。
3. **检查是否提前停止。** 未达到目标速率或数据核验失败时，程序报错退出。遥测或命令完成 P95 超过 2 秒、状态查询 P95 超过 1 秒时，阶梯模式停止当前类别升档，混合模式默认报错退出。这些阈值用于控制测试负载，生产目标需另行确定。
4. **核对结果完整性。** 多客户端跨窗口轮换查询，只有身份校验通过才计入去重设备数。用最后一行 `status_unique_devices` 对比 `total_devices`，不要用请求次数推算覆盖率。 检查 `errors`、`ack_errors`、`duplicate_deliveries` 和 `verified online`。启用重连后，查看 `reconnect` 后的 `connections` 行，比较 `target` 与 `online`。生成器用独占连接上的 PostgreSQL 临时表记录整轮收到的命令 ID，跨窗口和重连阶段也能识别重复。重复下发、待核对 ID 超过 15 万条或临时表写入失败均使测试失败。长测需为该表和唯一索引预留磁盘。每条命令携带独立幂等键，`command_transport_retries` 记录 HTTP 传输层重新取连接的次数。每个窗口的 `max_schedule_lag_ms` 是生成器最大发送延迟，完成延迟包含调度等待时间。

| 现象 | 优先检查 |
| --- | --- |
| 发送量低于目标 | 查看 `stats` 里的生成器、Broker 和业务容器资源占用，排除压测机饱和 |
| 收件快，完成慢 | 对比 `ingress_p95_ms` 和遥测完成 P95，查看 `iot_kafka_consumer_lag`、`iot_backlog_records` 及 `iot_backlog_oldest_seconds` |
| 命令创建快，回执慢 | 对比 `created_p95_ms` 和命令完成 P95，检查命令消费积压、MQTT 连接及 `ack_errors` |

查看积压前，确认 `iot_kafka_lag_sample_up` 和 `iot_backlog_sample_up` 为 1。指标采集失败时无法据此判断积压是否清空。

### 排查延迟尖峰

`mqtt_results` 汇总意外断连、ACK 错误和实际补发次数。提前退出时查 `connection_lost` 和 `ack_error`，两类日志各保留前 10 次。用 `stage` 区分无效下行、发布失败、重连失败和回执超时。发布失败的 `enqueue` 与 `puback` 分别记录调用发布接口和随后等待 MQTT 令牌的耗时。

`generator_wakeup_lag` 表示发流器资源检查任务比计划晚唤醒超过 1 秒。按 `epoch_ms` 和 `host_swap`、`postgres_io` 对齐。查看 `generator_sample` 的 `go_bytes`、`goroutines` 和累计 GC 周期、CPU 秒数，结合发流容器的主缺页、交换空间和 CPU、内存、I/O 等待判断延迟来源。缺失的可选计数器不代表等待为零。

每条流的 `schedule_histogram` 给出互斥的调度延迟分桶，依次以上界 1、2、5、10、50 毫秒和正无穷为界，包含右端点。每个窗口最后一次发送及最后两毫秒内的发送采用提前唤醒，仍等到计划时刻才发。对比 `generator_runtime` 的累计值增量，查看 Go 调度延迟与 GC 暂停。超过 1 和 10 毫秒的计数按直方图桶下界统计，是保守估计。Linux cgroup v2 可用时，`generator_cpu` 及 PostgreSQL、Kafka 采样还显示累计 CPU 节流次数和微秒数。预留发流 CPU 不隔离磁盘和内存。

Kafka 消费组稳定后，发流前等待各 Worker 首次完整、健康的采样，避免短测在首轮积压采样前就结束。等待 45 秒仍未就绪时打印缺失项并退出。

资源检查与诊断采样分别运行。数据库查询和批量服务抓取分别限时 6 秒和 35 秒。Docker 查询首次超时时丢弃不完整输出，记录 `resource_probe_retry`，只重试超时的查询一次。`docker ps` 和容器磁盘查询每次限时 4 秒，`docker stats` 首次限时 10 秒、重试限时 5 秒。资源采集总耗时达到 31 秒后，不再启动额外的 cgroup 查询，缺失项采用 Docker 内存用量。重试失败、其他采集错误或缺少必要容器时停测。资源检查同时核对工作目录、Docker 容器根文件系统和 PostgreSQL 数据目录的剩余空间。任一低于 15 GiB 或受监控容器内存占用达到 90% 时直接停测。发流器独立检查成功采样次数，45 秒没有增加时自行退出。

`metric_check` 分别输出 HTTP 抓取结果、指标完整性和观测到的健康信号。各服务要求 GC 指标，管理网关要求 HTTP 请求计数，其他服务要求数据库连接池占用、上限及等待次数和时长。Core 另查积压采样状态。每个 Worker 分别检查命令与遥测的 Kafka 积压、采样状态、Broker 可达性，以及两条消费循环、MQTT 和 TDengine 建表状态。建连期间持续检查基础指标。发流器输出 `mixed_start` 后，网关、接入和 Worker 还须返回处理耗时的总和与次数。在 `mixed_start` 和 `mixed_end` 之间，PostgreSQL 和每个服务目标必须各有一次完整采样。建连和重连阶段采样不能补足此要求，阶段切换不重置采样缺口计时。健康信号为零时单列 `degraded`，缺指标时列出 `missing`。未观测到异常不能证明所有业务正常。

脚本分别跟踪容器资源、PostgreSQL 和各业务副本的指标。只在成功采集后更新时间。收尾时逐项输出 `sample_health`，包含最后成功时间、成功次数与尝试次数之比、当前及最长连续失败次数。任何一项没有成功样本，或从启动到首次成功、相邻成功样本、末次成功到收尾的间隔超过 60 秒或出现时钟倒退，整轮失败。异常间隔打印 `sample_gap_seconds` 和来源。检查休眠、采样阻塞和资源竞争。不要用累计发流时长证明连续运行。

数据库阶段 `pg_command_create`、`dispatch`、`published`、`admit`、`sent`、`ack`、`retry`、`expire`、`recover` 均使用 `pg_command_` 前缀。创建、投递准入、回执另有 `_tx` 后缀，统计成功开启事务至提交或回滚结束的时间。操作达到 1 秒时在日志中记录阶段、耗时和已知命令 ID。用 `postgres_io` 中的 `blocked_transactions` 核对等待方和阻塞方进程、查询 ID 与事务年龄。采样可能错过短暂锁等待，事务年龄也不能当作等待时长。

`breakdown` 按窗口输出计划发起到实际发起（`schedule_p95_ms`）、实际发起到完成（`send_to_commit_p95_ms`）、平台收件或创建命令到完成（`after_ingress_p95_ms`）。最后一项仅含时钟顺序正常的 `ordered_count` 个样本。各阶段分别计算分位数，不能直接相加。

定位命令延迟时，先检查管理网关的 `iot_pipeline_duration_seconds_count`。按相邻采样点的增量统计每一次创建命令的 RPC 尝试，重试会再次计数。以下阶段使用同一组指标。

| 阶段 | 含义 |
| --- | --- |
| `command_create_rpc` | Core 成功返回 |
| `command_create_circuit_open` | 网关本地熔断，调用没有发往 Core |
| `command_create_timeout` | RPC 超过期限，需按幂等键核对结果 |
| `command_create_unavailable` | 调用返回不可用，需检查连接和 Core 依赖 |
| `command_create_error` | 其他错误，包括参数校验和业务冲突 |

从 `generator_sample active_s=0` 开始对照相邻的 `generator_runtime` 计数，剔除建连阶段。窗口末采样包含对账时间，连续发流时可能与下一窗口重叠。`epoch_ms` 可用于对齐发流器和数据库采样。`live_bytes` 是最近一次 GC 统计的存活堆，`stack_bytes` 是栈占用。

`sender` 按流输出发送端等待。每条流最多有 128 个在途请求。`slot_waits` 统计遇到满额且在计划时刻后才恢复的次数。`max_slot_wait_ms` 计算超过计划时刻的最长等待，包含唤醒后的调度时间。`response_p95_ms` 从实际开始发送算起，遥测计到 MQTT 发布调用结束，命令计到创建请求结束（含重试）。两者都不能代替数据库完成时间。若调度延迟高而发送位空闲，检查发流器调度和宿主机负载。若发送位耗尽，先看对应接口的响应及下游等待。

若容器提供 cgroup v2 压力统计，PostgreSQL 与 Kafka 的内存采样行还会输出 `cpu_some_us`、`io_some_us` 和 `memory_some_us`。它们是至少一个任务因等待 CPU、I/O 或内存而停顿的累计微秒数。用相邻增量除以实际采样间隔（微秒）得到该时段的停顿比例。容器重启后重新取基线，缺少字段表示采不到。结合 WAL 同步次数和耗时的增量、连接池等待及发流延迟判断多个服务是否同时变慢。

结合 `snapshot` 时间、容器 CPU 和内存、`postgres_io` 的 WAL 增量、检查点写入与同步耗时增量、活跃连接等待事件和 Kafka Lag 对齐异常窗口。脚本采集 `iot_pipeline_duration_seconds` 的累计和及次数，按服务与阶段做差可得区间平均值。接入服务记录收件及发布耗时，Worker 记录 Kafka 消息年龄、收件查询、TDengine 写入、完成标记、命令准入、MQTT 发布与回执入库。消息年龄包含本机队列等待，跨主机分析需先核对时钟。

对照每个副本连接池的占用数和上限。将 `go_sql_wait_duration_seconds_total` 增量除以 `go_sql_wait_count_total` 增量，可估算每次排队获取数据库连接的平均等待时间。末尾的 `final_metrics` 补采发流结束时的计数。连接池统计覆盖该进程内的全部数据库操作，不能直接当成单条遥测的 P95。

`postgres_io` 的 `receipt_seq_scans` 和 `receipt_seq_rows` 分别统计 `telemetry_receipts` 的顺序扫描次数和累计读取行数。新库启动后重点观察这两个计数的增量。如果收件表增长时反复整表扫描，检查批量查重和回执查询是否按租户、设备和消息 ID 使用主键。

压测库配置 `bgwriter_delay=50ms`、`bgwriter_lru_maxpages=512` 和 `default_toast_compression=lz4`。对比相邻 `postgres_io` 采样中的 `client_relation_write_bytes`（前台关系文件写入字节数）、`bgwriter_buffers`（后台写出的缓冲页数）和 `bgwriter_limit_hits`（后台写入达到单轮上限的次数）增量，判断写入压力是否转移到前台。计数覆盖整套压测数据库实例。

压测库的 `CAPACITY_COMMIT_DELAY_US` 可设为 0 至 100000 微秒，默认 0。设置为正数时，至少有另一个活动事务时才会等待，给并发事务合并 WAL 同步的机会。等待也会增加部分请求的延迟。保持相同发流速率，比较每秒同步次数、等待及端到端 P95。用 `postgres_io` 复核实际生效的参数和持久化设置。该选项只影响隔离压测库。

压测库开启 `track_wal_io_timing` 和 `track_io_timing`。对相邻两次 `postgres_io` 采样，用 `wal_sync_ms` 增量除以 `wal_sync` 增量，得到区间内每次 WAL 同步的平均毫秒数。写入耗时同理，使用 `wal_write_ms` 和 `wal_write`。这两组值只统计普通 WAL I/O。单独用 `wal_init_bytes`、`wal_init_write_ms`、`wal_init_sync_ms` 观察新日志段的初始化。计数没有增长或重置时跳过该区间。对照 Worker 的 `telemetry_complete` 和 Kafka 消息年龄，区分数据库等待与消费积压。`telemetry_receipt`、`tdengine_write`、`telemetry_complete` 都按操作计时。一次操作可能包含多条遥测。Grafana 的 `iot_tdengine_write_total{result="ok"}` 按成功写入的遥测条数计数，重试可能重复写入。用生成器逐条核验结果统计完成量。

`wal_unflushed_bytes` 是采样时 WAL 插入位置和持久化位置的字节差。`wal_buffers_full` 和 `wal_fpi` 是累计值，分别记录 WAL 缓冲区写满次数和整页镜像数量。如果未刷盘字节持续上升，同时出现 `LWLock/WALWrite` 或 `IO/WALSync` 等待，对照宿主机存储延迟和检查点时间。瞬时值为零也可能漏掉两次采样之间的阻塞。

`host_swap` 记录宿主机的采样时间和累计换入、换出字节数，不支持时显示 `unavailable`。相邻有效样本还提供间隔 `interval_ms`、换入量 `delta_in_bytes` 和换出量 `delta_out_bytes`。首个样本、时钟未前进或计数器回退时不计算增量。Docker 使用虚拟机时，另看 PostgreSQL 采样行的 `guest_available_kib` 和 `guest_swap_in_pages`、`guest_swap_out_pages` 增量，区分宿主机和虚拟机的内存压力。容器的 `swap_bytes` 是当前交换空间用量，`pgmajfault` 是累计主缺页次数。

检查 `checkpoints_requested`、`wal_fpi_bytes` 增量和数据库日志，确认检查点的触发原因和整页镜像写入量。用 `client_relation_extend_ms`、`client_relation_read_ms`、`client_relation_write_ms` 区分客户端后端进程在数据文件扩展、读取和写回上的等待。累计时间包含并行进程，不能直接当成单次请求耗时。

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
