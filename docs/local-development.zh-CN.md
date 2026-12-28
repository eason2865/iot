# 本地开发与部署

[English](local-development.md) | 简体中文 · [项目首页](../README.zh-CN.md)

以 Docker Desktop 的 kind Kubernetes 为例。Docker Compose 运行 PostgreSQL、Kafka、TDengine，也可启动监控和模拟器。Kubernetes 运行 EMQX 和平台服务。以下命令在仓库根目录执行，kubectl 指向本地开发集群。

## 启动依赖与应用

应用使用当前 SQL 初始化的数据库。已有旧版本联调环境时，将 `IOT_POSTGRES_DSN` 指向一个空的应用数据库。本地预检和 PostgreSQL 初始化容器使用该 DSN 的主机与端口。部署前可运行 `scripts/helm-deploy-local.sh --template` 查看最终清单。

本地 Compose 使用 PostgreSQL 19，将独立数据卷 `iot-postgres-19-data` 挂载到 `/var/lib/postgresql`。原有 PostgreSQL 16 数据卷保留。需要保留数据时，先备份旧库，在独立卷初始化当前表结构，只导入兼容的业务字段。重启新库并核对租户、设备、账号和角色权限后再切换。

准备启用了 Kubernetes 的 Docker Desktop、Docker Compose、kubectl、Helm、Python 3、项目规定的 [Go 工具链](../go.mod)、Node.js 26 和 pnpm 12.30.1。镜像默认使用宿主机 CPU 架构，用 `make image GOARCH=amd64` 或 `make image GOARCH=arm64` 可指定目标架构。Compose 使用外部 `kind` 网络。Kafka 向 Kubernetes 客户端公布 `192.168.65.254:29092`，向宿主机客户端公布 `localhost:9092`。实际网关地址不同时，同时调整 Kafka 公布地址和部署脚本的 `DOCKER_GATEWAY_HOST`。显式指定网关 IP 时，预检 Pod 和四个业务 Deployment 都将 `host.docker.internal` 映射到该 IP。使用域名作为网关时，在 DSN 中填写集群能解析的域名。

本地 Kafka 使用新卷 `iot-kafka-kraft-data`，首次启动为空库，原有 `iot-kafka-data` 卷保持不变。已有环境切换前应处理完积压，按需导出主题数据和消费位点。

1. 启动数据依赖并构建应用镜像。

   ```sh
   docker compose -f monitoring/docker-compose.yml up -d --wait postgres kafka tdengine
   make image
   ```

   `make image` 为同一镜像打上 Chart 应用版本和 `iot-app:local` 两个标签，Compose 模拟器默认使用后者。可通过 `APP_IMAGE` 为 Compose 或 Helm 部署脚本指定镜像。

2. 在空集群上安装 EMQX 并部署应用。脚本校验 Operator 安装清单的 SHA-256，等待 CRD 和控制器就绪，创建回调凭据并启动单节点 Broker。已有可用的 Broker 时，省略 `--with-emqx`。旧版集群的处理见 [EMQX 部署说明](../deploy/emqx/README.zh-CN.md)。

   ```sh
   scripts/helm-deploy-local.sh --with-emqx
   scripts/port-forward-local-monitoring.py
   curl -fsS http://127.0.0.1:18080/readyz
   ```

   部署脚本从 Pod 检查依赖网络，准备镜像与凭据并等待服务就绪。使用 `IOT_VALUES_FILE` 加载额外的 Helm values。本地默认启用 gRPC mTLS 和 PostgreSQL 结构初始化。使用独立数据库角色部署时，参照[生产数据库发布步骤](production-deployment.zh-CN.md#生产配置与数据库发布)。

部署脚本启动时固定 kubectl 上下文，也可用 `IOT_KUBE_CONTEXT` 指定。Docker Desktop 的 kind 模式将镜像导入该集群的所有节点。独立的命名 kind 集群按 kubeconfig 的集群名导入，例如 `IOT_KUBE_CONTEXT=kind-lab scripts/helm-deploy-local.sh` 使用集群 `lab`。运行部署和监控脚本前可统一导出 `IOT_KUBE_CONTEXT`。端口转发、ServiceAccount 和 Prometheus 服务发现均使用所选集群及 `NAMESPACE`。仅转发容器挂载所选本地 kubeconfig。

## 本地固件仓库

启动独立的 SeaweedFS 和本地 HTTPS 代理。凭据、测试 CA 和访问地址见[本地 S3 固件仓库](ota.md#本地-s3-固件仓库)。

```sh
make ota-local
```

## 登录控制台

按[初始账号与服务凭据](console.md#初始账号与服务凭据)创建人员账号和会话签名配置，再按[控制台部署步骤](console.md#构建和部署)创建 `iot-console` Secret。在 Helm values 中设置 `console.existingSecret: iot-console`，将该文件通过 `IOT_VALUES_FILE` 传给部署脚本。发布后打开 `http://127.0.0.1:18080/console/`，使用已配置的人员账号登录。

开发前端时在 `web/` 启动 Vite。开发服务器将控制台 API 请求转发到本机 18080 端口。直接从源码运行网关时，在 `web/` 执行 `VITE_API_TARGET=http://127.0.0.1:8080 pnpm dev`。[构建及前端联调](console.md#构建和部署)

## 监控与模拟器

```sh
docker compose -f monitoring/docker-compose.yml up -d grafana demo
curl -fsS http://127.0.0.1:18084/healthz
```

模拟器会创建租户与设备、发布 MQTT 遥测、创建命令并回 ACK。[Compose](../monitoring/docker-compose.yml) 默认创建五个租户，每个十台设备。给控制台账号授予相应租户权限后即可查看记录。如果覆盖了本地 API 令牌和 MQTT 服务密码，部署脚本和 Compose 使用同一份凭据。模拟器收到 `ack-receipt` 后停止重发，另保留执行结果 7 天。重复下发同一命令时会返回原结果。

Prometheus 通过只读 ServiceAccount 逐 Pod 抓取指标，访问地址为 `http://127.0.0.1:9090`。Grafana 地址为 `http://127.0.0.1:3000`，本地初始账号和密码均为 `admin`，预置了总览、管理 API、数据链路和 Core 看板。用 `docker compose -f monitoring/docker-compose.yml --profile tracing up -d tempo` 启动 Tempo。在 Helm overlay 中设置 `tracing.batcher: otlpgrpc`，并将 `tracing.endpoint` 指向 Pod 可达的 OTLP gRPC 地址（4317 端口）。Compose 默认仅绑定回环地址，可通过 `TEMPO_BIND_IP` 指定集群可达的本机接口，再用该 overlay 滚动更新业务 Pod。[链路追踪与运维 Agent 配置](production-deployment.zh-CN.md#运维-agent)

导入[告警规则模板](../monitoring/grafana/alerts/)后，看板中的规则链接才可打开。示例的联系人名为「钉钉」。导入前将 `notification_settings.receiver` 设为实际联系人名称，可选择钉钉、企业微信、邮件、Slack、Microsoft Teams 或 Webhook。在终端中设置 `GRAFANA_ADMIN_PASSWORD`，以下命令导入 HTTP 5xx 规则。替换文件名可继续导入健康检查请求速率和死信告警规则。

```sh
curl --fail-with-body -u "admin:${GRAFANA_ADMIN_PASSWORD}" \
  -H 'Content-Type: application/json' -H 'X-Disable-Provenance: true' \
  --data-binary @monitoring/grafana/alerts/management-api-http-5xx.json \
  http://localhost:3000/api/v1/provisioning/alert-rules
```

更新已有规则时调用 `PUT /api/v1/provisioning/alert-rules/{uid}`。使用钉钉 Webhook 示例时，将[钉钉消息模板](../monitoring/grafana/notifications/dingtalk.tmpl)保存到 `iot.dingtalk` 模板组，再由联系人引用。机器人地址保存在 Grafana 内。运行 `python3 scripts/test-grafana-notification-template.py -v` 调用模板预览 API 验证消息体。[Grafana 自动告警分析](production-deployment.zh-CN.md#grafana-自动告警分析)

## 全链路验证

从仓库根目录运行以下命令。直接运行 `go test ./...` 时，缺少依赖的用例可以跳过，退出码为 0 不能证明完整链路已验证。

| 命令 | 范围 |
| --- | --- |
| `make test` | 测试工具自检和无需外部服务的 Go 测试 |
| `make test-integration` | 独立 PostgreSQL、Kafka、TDengine、EMQX，另测 Kafka 认证、本地 S3 和 4 GiB 固件登记 |
| `make test-e2e` | 构建临时镜像，从空库验证遥测、命令回执、故障恢复、归档读回与分区维护 |
| `make test-race` | 在隔离中间件上用 Go 竞态检测器运行常规测试 |
| `make test-frontend` | 重新构建当前控制台源码，成功后运行前端单测和浏览器回归 |
| `make test-all` | 集成、竞态、全链路、格式、领域依赖、静态检查、Helm、控制台构建、单测与浏览器回归 |
| `make test-report` | 按入口查看最近一次运行的版本、耗时、用例覆盖、错误及跳过原因 |

快速检查需要 Go、Python 3 和 Make。完整验证还需要 Docker Compose v2、OpenSSL、Helm、Ruby、Node.js、pnpm 和浏览器依赖，预留固件测试所需的 4 GiB 以上额外空间。若使用已安装的 Chrome，运行 `PLAYWRIGHT_CHANNEL=chrome make test-all`。S3 和浏览器用例分别需要本机 18333、18443 和 4179 端口空闲。基础中间件使用临时端口。

测试入口覆盖外部 `GOFLAGS`，清除 `NODE_OPTIONS` 等测试筛选参数，保留代理、缓存和浏览器选择。本地集成测试使用本次创建的服务。快速、集成和竞态测试先由 Go 列出可执行用例，按包路径和名称选择，再逐项核对顶层测试结果。漏跑、意外执行或失败都会导致该阶段失败。单独安排的用例不算跳过，入选后跳过任何顶层测试或子测试都会导致该阶段失败。不同阶段可能重复执行同一用例，计数按阶段展示。

前端单测按文件和用例名核对注册与通过记录。空文件、跳过的测试组或用例、待实现用例都会导致失败，原因留空也一样。入口使用真实 Node 子进程检查这些场景。完整测试还通过 promtool 校验 Grafana 的 Kafka 查询和 Helm 渲染后的 KEDA 查询。Playwright 禁止 `test.only`，并按项目和用例 ID 核对发现列表与运行结果。

测试环境退出时清理本次创建的容器、网络、卷、临时镜像及证书，保留下载的公共依赖镜像和用户缓存目录中各入口的最新摘要。快速测试不会覆盖完整验证记录。提交、标签或工作区内容变化后，`make test-report` 会将旧结果标为 `STALE`。测试结束时若检测到版本或工作区变化，原本通过的结果会直接标为 `STALE`。中断显示 `INTERRUPTED`。只有 `PASS` 返回零退出码。长时间压测需单独启动。CI 另行核对多架构镜像与 Protobuf 生成文件。

要复用已经启动的独立联调环境，可运行以下命令。用例会创建租户、设备、命令和遥测，运行结束后数据仍保存在测试库中。宿主机上的 `POSTGRES_DSN` 应连接部署使用的业务库，`KAFKA_BROKERS` 和 `EMQX_URL` 应连接同一套消息服务；使用自定义凭据时，同时设置 `MANAGEMENT_API_TOKEN` 和 `EMQX_PASSWORD`。当前补写用例写入 `iot.telemetry_v2`，整套测试请使用独立 TDengine 实例，保持 Worker 的默认库表，并将宿主机 `TDENGINE_DSN` 指向该实例的 `/iot`。

```sh
go build -o bin/dlq-replay ./cmd/dlq-replay
export PATH="$PWD/bin:$PATH"
export IOT_E2E_API_URL=http://127.0.0.1:18080
IOT_E2E=1 IOT_E2E_LOAD=1 go test -count=1 -v -run '^TestE2E' ./internal/acceptance ./cmd/dlq-replay
```

这些用例覆盖设备回执与物模型拒绝、多租户造流、TDengine 积压补写和批量死信重放。大载荷补写用例会向业务库写入 500 条样本，载荷合计 375 MiB。若就绪检查通过，但命令 POST 在本地端口转发上出现 EOF 或超时，可通过临时 NodePort 访问管理网关，将 `IOT_E2E_API_URL` 改为测试机可达的入口。若前面还有 HTTP 代理，可关闭上下游连接复用后重试。测试完移除临时入口。

AI 告警助手需单独联调。用 Grafana 测试规则触发并恢复一次告警，在会话中核对服务和时间窗口。验证设备指令时，确认后按命令 ID 核对模拟设备的 ACK；验证单条死信重放时，先修复原因，再重复确认同一记录，核对下游只处理一次。[告警会话操作与权限](console.md#ai-告警助手)

## 容量测试

测试场景、运行参数、指标解释及万设备实测数据见[压测指南](load-testing.md)。脚本会创建独立的 Compose 环境，无需启动本地 Kubernetes。请将设备全链路压测与 PostgreSQL 混合基准分开运行。

## 死信重放

先检查退出码，再判断是否有待处理记录。工具会校验主题及消费组分配，同一阶段同一时刻只运行一个实例。每个分区读到首次拉取时的高水位或达到本轮重放上限后结束。连不上 Kafka、加组失败、分区不全、读取失败或提交位点失败都会以非零状态退出。`-idle-timeout` 限制等待 Kafka 响应的时间，超时不能证明队列为空。

工具按分区编号和起始位点确定轮换顺序，每个分区每轮最多读取 16 条。出现 `expired offsets [a,b)` 时，先核对该分区的备份。接受损失后，在预览和执行时都加 `-resume-earliest` 从 b 恢复。Kafka 已删除的消息无法通过此操作找回。

预览按分区列出已扫描范围的独占结束位点 `endExclusive`。每个计划动作带有来源、分区、位点、SHA-256 和校验后的租户、设备、命令或消息 ID，不打印原始载荷。`confirm` 令牌包含整批摘要和各分区结束位点。正式执行仅处理本次预览的范围，新到记录留给下一批。分区、起始位点、过期缺口、范围内记录或计划动作有变化时，工具在写入前停止，需重新预览。

`-limit` 默认最多选择 100 个动作，`-scan-limit` 默认最多检查 10,000 条原始记录，包含其他阶段和无效记录。先达到任一上限就结束规划。即使 `planned=0`，确认后也会推进扫描过的位点。计划数据上限为 64 MiB，每次调用的总期限为 10 分钟。超出预算时减小上限并重新预览。

工具逐条提交已处理动作的进度，扫描末尾再合并提交各分区剩余的跳过记录。临时失败会停止执行并保留失败位点。`planned` 包含执行时才发现永久冲突的 ACK，以 `replayed` 和 `skipped` 核对结果。

每次必须指定一个已知的 `-stage`。工具固定使用 `iot-dlq-replay-<stage>`，各阶段独立推进位点，不支持全阶段消费或覆盖消费组。`-limit` 和 `-idle-timeout` 必须大于零。先核对主题、分区和偏移。控制台单条重放有独立登记，同一条记录只选一种方式处理。若发布后提交位点前发生中断，或 Kafka 已清除消费组位点，重试前先核对下游结果。

1. 根据告警确定失败阶段，用 `-dry-run` 检查记录。该操作保留 Kafka 消费位点。

   ```sh
   kubectl exec -n iot deploy/device-worker -- /usr/local/bin/dlq-replay \
     -brokers '<bootstrap>:9092' -stage '<stage>' -limit 20 -scan-limit 10000 -dry-run
   ```

2. 先修复根因。重放可能触发仍在待发状态的命令，操作前核对设备。ACK 阶段的重放只补写回执。
3. 核对计划后，保留原参数，将 `-dry-run` 换成 `-confirm '<完整令牌>'`，复制 `confirm=` 后的全部值，包括冒号和位点。每批重新预览，在 Kafka 死信保留期内完成恢复。

## 从源码运行单个服务

启动所需依赖后，参照 [`.env.example`](../.env.example) 设置连接地址、凭据与开发参数。需要控制台时先执行 `make web-build`。在每个终端导出已配置的环境变量，每个终端执行下面的一行。同一主机上的 HTTP 服务使用独立端口。

```sh
go run ./cmd/iot-core
LISTEN_ADDR=127.0.0.1:8080 go run ./cmd/management-api
LISTEN_ADDR=127.0.0.1:8081 go run ./cmd/telemetry-ingestor
LISTEN_ADDR=127.0.0.1:8082 go run ./cmd/device-worker
```

本地按示例设置 `EMQX_CLIENT_ID_SUFFIX=local`。Core 按完整 MQTT 客户端 ID 识别接入与 Worker 的服务身份。启动多个同类实例时，每个实例使用独立后缀。

单独运行 Go 集成用例时，将 `IOT_POSTGRES_TEST_DSN` 指向独立测试数据库可启用 PostgreSQL 集成测试，测试自行创建和清理 schema。
