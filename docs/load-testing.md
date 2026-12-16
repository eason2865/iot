# 压测指南

[项目首页](../README.zh-CN.md) · [本地开发与部署](local-development.zh-CN.md) · [生产部署](production-deployment.zh-CN.md)

根据要回答的问题选择测试。两组测试请分开运行，避免数据库造数和设备模拟器争用 CPU、内存及磁盘。

| 要回答的问题 | 测试入口 | 主要看什么 |
| --- | --- | --- |
| 设备上报后多久能查到测点？命令多久收到回执？ | [全链路压测](#全链路压测) | 目标速率、完成延迟、积压、重连在线数 |
| 数据量增加后，总览和历史查询会不会拖慢写入？ | [PostgreSQL 混合负载](#postgresql-混合负载) | 写入、总览、曲线、CSV 和预测取数的 P95，表和索引增长 |

**连接数和上报速率要分开设定。** 例如 10,000 台设备每 100 秒上报一次，平均为 100 条/秒。若每台每 10 秒上报一次，目标就变为 1,000 条/秒。下方万设备实测采用前一种负载，按固定速率轮流发送，未模拟整点集中上报。

## 全链路压测

从仓库根目录运行。准备 Docker、Docker Compose、Make、[项目指定的 Go 工具链](../go.mod)、Node.js 24 和 [pnpm](../web/package.json)。无需预先部署 Kubernetes。已有当前代码构建的本地镜像时，可设置 `APP_IMAGE` 跳过构建。

### 先跑小规模测试

```sh
make image
scripts/test-capacity.sh -devices=100 -seconds=10 -sweep -reconnect
```

[压测脚本](../scripts/test-capacity.sh)为每次运行创建独立的 Compose 项目和数据库，启动四个业务服务及依赖，退出时删除本次容器、网络和数据卷。构建的应用镜像会保留。脚本检测到容器内存使用率达到 90% 或工作目录所在磁盘可用空间不足 15 GiB 时会尝试停止造流。

生成器在 PostgreSQL 预置五个租户的设备身份，每台模拟设备都通过 EMQX 认证并订阅命令。压测不计注册耗时。`-sweep` 在正式加压前让每台设备上报一次并逐条核验，速率上限为 100 条/秒。`-reconnect` 在最后断开全部设备，最多并发重连 32 台。

### 找到开始积压的负载

```sh
CAPACITY_PARTITIONS=6 CAPACITY_WORKERS=2 scripts/test-capacity.sh \
  -devices=1000 -seconds=10 -telemetry=500 -commands=200 -api=50
```

默认依次测试遥测、命令和设备状态查询。每类负载逐档增加到指定上限，设为 0 可跳过该类。上例遥测依次为每秒 50、100、250、500 条，命令依次为每秒 10、50、100、200 条。预热单独计数。

比较 Worker 副本数时，固定镜像、机器资源、负载和 Kafka 分区数，只调整 `CAPACITY_WORKERS`。分区数和副本数均默认为 1，取值为 1 至 6，副本数不能超过分区数。观察相同负载下的完成延迟和积压消退时间。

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
| `-seconds` | 阶梯模式每档秒数，1–60 | 10 |
| `-mixed` | 三种负载同时运行的计划时长，10 秒至 24 小时，取整秒 | 0，阶梯模式 |

混合模式要求三种负载均大于 0。每个窗口最多发送 30 秒，核验完成后再开下一窗口。上例计划发送 6,000 条遥测和 1,200 条命令，状态查询次数取决于接口响应速度。需要每台设备至少上报一次时，另加 `-sweep`。

延长测试可将 `-mixed` 改为 `5m` 或 `1h`。同时记录 `active_s` 和 `wall_s`，前者累计计划发送时间，后者还包含窗口间的核验时间。建连和重连单独计时。

### 判断结果

按以下顺序检查输出。即使最后出现 `verified`，阶梯测试也可能提前停止升档。

1. **核对发送量。** 比较 `attempted`、`accepted` 与目标速率乘以窗口秒数。MQTT 发布成功后，脚本还会按租户、设备和消息 ID 核对 PostgreSQL 完成标记及 TDengine 中的 `soc=50` 测点。命令按 ID 核对数据库中的 `acked` 状态。
2. **核对延迟。** 读取每个窗口的 `p50_ms`、`p95_ms` 和 `p99_ms`。遥测从客户端发送计到 Worker 写完 TDengine、完成标记在 PostgreSQL 提交。命令从客户端提交计到成功回执入库。状态查询计到客户端读完并核对响应。具体计算见[测量实现](../scripts/loadtest/measure.go)。
3. **检查是否提前停止。** 未达到目标速率、遥测或命令完成 P95 超过 2 秒、状态查询 P95 超过 1 秒时，阶梯模式停止当前类别升档，混合模式报错退出。这些阈值用于控制测试负载，生产目标需另行确定。
4. **核对结果完整性。** 检查 `errors`、`ack_errors`、`duplicate_deliveries` 和 `verified online`。启用重连后，查看 `reconnect` 后的 `connections` 行，比较 `target` 与 `online`。重复下发计数需要单独检查，即使进程退出码为 0。

| 现象 | 优先检查 |
| --- | --- |
| 发送量低于目标 | 查看 `stats` 里的生成器、Broker 和业务容器资源占用，排除压测机饱和 |
| 收件快，完成慢 | 对比 `ingress_p95_ms` 和遥测完成 P95，查看 `iot_kafka_consumer_lag`、`iot_backlog_records` 及 `iot_backlog_oldest_seconds` |
| 命令创建快，回执慢 | 对比 `created_p95_ms` 和命令完成 P95，检查命令消费积压、MQTT 连接及 `ack_errors` |

查看积压前，确认 `iot_kafka_lag_sample_up` 和 `iot_backlog_sample_up` 为 1。指标采集失败时无法据此判断积压是否清空。

## PostgreSQL 混合负载

准备独立的 PostgreSQL 16 测试库，账号需有创建 schema 的权限。将测试库的 PostgreSQL 连接 URL 导出为环境变量 `IOT_POSTGRES_TEST_DSN`。基准会创建单独的 schema，正常结束时自动删除。未设置时 Go 会跳过基准。请勿使用生产库。

```sh
: "${IOT_POSTGRES_TEST_DSN:?请先设置独立 PostgreSQL 测试库的连接串}"
go test ./internal/console -run '^$' -bench '^BenchmarkFleetMixedLoad$' \
  -benchtime=30x -count=1 -timeout=90m -v -args -fleet-devices=50
```

[基准程序](../internal/console/fleet_capacity_benchmark_test.go)按每台每分钟一条生成 30 天数据。每轮并发查询 24 小时租户总览、31 天设备曲线、CSV 和预测历史，另一路每 10 毫秒尝试写入一条，并从独立连接检查可见性。这里测的是 **PostgreSQL 历史查询回退路径**，未接入 TDengine 读取器，也不经过 MQTT 或 Kafka。

将 `-fleet-devices` 改为下表的设备数可复跑不同规模。大规模造数需为表、索引、WAL 和临时文件预留空间。5.0 的最大一组仅表和索引就占约 31,206 MiB。

| 设备数 | 初始行数 | 5.0 写入 P95 | 5.0 总览 P95 |
| ---: | ---: | ---: | ---: |
| 50 | 2,160,000 | 15.79 ms | 26.43 ms |
| 232 | 10,022,400 | 11.42 ms | 62.37 ms |
| 1,158 | 50,025,600 | 10.63 ms | 482.10 ms |

以上为本地 30 轮基准。最大一组曲线、CSV、预测取数 P95 分别为 3,661、3,660、3,663 毫秒。造数时的表结构仍含一个随后移除的原文索引。复测时同时记录实际写入量 `samples-written`、写入可见延迟 `visible-p95-ms`、表增长 `table-growth-B` 和索引增长 `index-growth-B`。

## 万设备参考结果（版本 5.0）

本地 Apple M4、Docker Desktop，五个租户、10,000 个 MQTT 连接、6 个 Kafka 分区、2 个 Worker。两轮均为每秒 100 条遥测、20 条命令和 1 个并发状态查询客户端。表中延迟取各窗口 P95 的最大值。

| 计划发送 / 实际耗时 | 遥测 / 命令 / 状态查询次数 | 遥测 P95 | 命令 P95 | 状态查询 P95 | 重连在线数 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 60 / 61.9 秒 | 6,000 / 1,200 / 149,471 | 28.25 ms | 953.81 ms | 0.83 ms | 10,000 / 10,000 |
| 300 / 310 秒 | 30,000 / 6,000 / 732,024 | 1,187.96 ms | 1,808.34 ms | 1.19 ms | 9,999 / 10,000 |

60 秒独立复测中，重连耗时 87.52 秒，未发现重复下发或 ACK 错误。300 秒运行完成了全部发送窗口，但重连时同机恢复了大批量数据库造数并启动测试集群，少一台在线，整轮未通过。另一次与造数并行的混合测试在第四个窗口触发停止条件。

这些短测可用于相同条件下的回归对照。评估生产容量时，还需按现场采样间隔、实际载荷、查询并发和部署资源进行长时间测试，并观察负载下降后积压能否清空。
