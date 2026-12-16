# 本地开发与部署

[English](local-development.md) | 简体中文 · [项目首页](../README.zh-CN.md)

以 Docker Desktop 的 kind Kubernetes 为例。Docker Compose 运行 PostgreSQL、Kafka、TDengine，也可启动监控和模拟器。Kubernetes 运行 EMQX 和平台服务。以下命令在仓库根目录执行，kubectl 指向本地开发集群。

## 启动依赖与应用

应用使用当前 SQL 初始化的数据库。已有旧版本联调环境时，将 `IOT_POSTGRES_DSN` 指向一个空的应用数据库。本地预检和 PostgreSQL 初始化容器使用该 DSN 的主机与端口。部署前可运行 `scripts/helm-deploy-local.sh --template` 查看最终清单。

准备启用了 Kubernetes 的 Docker Desktop、Docker Compose、kubectl、Helm、Python 3、项目规定的 [Go 工具链](../go.mod)、Node.js 24 和 pnpm 11.25.0。镜像默认使用宿主机 CPU 架构，用 `make image GOARCH=amd64` 或 `make image GOARCH=arm64` 可指定目标架构。Compose 使用外部 `kind` 网络。Kafka 向 Kubernetes 客户端公布 `192.168.65.254:29092`，向宿主机客户端公布 `localhost:9092`。实际网关地址不同时，同时调整 Kafka 公布地址和部署脚本的 `DOCKER_GATEWAY_HOST`。显式指定网关 IP 时，预检 Pod 和四个业务 Deployment 都将 `host.docker.internal` 映射到该 IP。使用域名作为网关时，在 DSN 中填写集群能解析的域名。

1. 启动数据依赖并构建应用镜像。

   ```sh
   docker compose -f monitoring/docker-compose.yml up -d --wait postgres kafka tdengine
   make image
   ```

   `make image` 为同一镜像打上 Chart 应用版本和 `iot-app:local` 两个标签，Compose 模拟器默认使用后者。可通过 `APP_IMAGE` 为 Compose 或 Helm 部署脚本指定镜像。

2. 根据 [EMQX 部署说明](../deploy/emqx/README.zh-CN.md)安装固定版本的 Operator。空集群先准备本地认证回调 Secret，再创建 EMQX。应用部署脚本会用同一令牌更新这个 Secret。

   ```sh
   export IOT_CORE_MQTT_AUTH_TOKEN="${IOT_CORE_MQTT_AUTH_TOKEN:-local-mqtt-auth-token}"
   kubectl create namespace emqx --dry-run=client -o yaml | kubectl apply -f -
   kubectl -n emqx create secret generic iot-runtime-secrets \
     --from-literal=IOT_CORE_MQTT_AUTH_TOKEN="$IOT_CORE_MQTT_AUTH_TOKEN" \
     --from-literal=EMQX_AUTHN_HEADERS_JSON="$(IOT_AUTH_CALLBACK_TOKEN="$IOT_CORE_MQTT_AUTH_TOKEN" python3 scripts/emqx-auth-headers.py)" \
     --dry-run=client -o yaml | kubectl apply -f -
   kubectl apply -f deploy/emqx/cluster.local.yaml
   kubectl wait --for=condition=Ready emqx/emqx -n emqx --timeout=10m
   ```

3. 执行部署脚本，打开 API 与监控连接。

   ```sh
   scripts/helm-deploy-local.sh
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

开发前端时在 `web/` 启动 Vite。开发服务器将控制台 API 请求转发到本机 18080 端口。[构建及前端联调](console.md#构建和部署)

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

要在本地复现版本标签的发布检查，先执行 `make image`，再执行 `scripts/test-release-e2e.sh`。脚本在独立 Compose 网络中启动四个业务服务和 EMQX、Kafka、PostgreSQL、TDengine，验证依赖中断和恢复期间的遥测收件与命令回执，再运行端到端用例，退出时清理测试容器和卷。GitHub Actions 中可单独查看 **Release E2E** 的结果。

要复用已经启动的独立联调环境，可运行以下命令。用例会创建租户、设备、命令和遥测，运行结束后数据仍保存在测试库中。宿主机上的 `POSTGRES_DSN` 应连接部署使用的业务库，`KAFKA_BROKERS` 和 `EMQX_URL` 应连接同一套消息服务；使用自定义凭据时，同时设置 `MANAGEMENT_API_TOKEN` 和 `EMQX_PASSWORD`。当前补写用例写入 `iot.telemetry_v2`，整套测试请使用独立 TDengine 实例，保持 Worker 的默认库表，并将宿主机 `TDENGINE_DSN` 指向该实例的 `/iot`。

```sh
go build -o bin/dlq-replay ./cmd/dlq-replay
export PATH="$PWD/bin:$PATH"
export IOT_E2E_API_URL=http://127.0.0.1:18080
IOT_E2E=1 IOT_E2E_LOAD=1 go test -count=1 -v -run '^TestE2E' ./internal/platform ./cmd/dlq-replay
```

这些用例覆盖设备回执与物模型拒绝、多租户造流、TDengine 积压补写和批量死信重放。大载荷补写用例会向业务库写入 500 条样本，载荷合计 375 MiB。若就绪检查通过，但命令 POST 在本地端口转发上出现 EOF 或超时，可通过临时 NodePort 访问管理网关，将 `IOT_E2E_API_URL` 改为测试机可达的入口。若前面还有 HTTP 代理，可关闭上下游连接复用后重试。测试完移除临时入口。

AI 告警助手需单独联调。用 Grafana 测试规则触发并恢复一次告警，在会话中核对服务和时间窗口。验证设备指令时，确认后按命令 ID 核对模拟设备的 ACK；验证单条死信重放时，先修复原因，再重复确认同一记录，核对下游只处理一次。[告警会话操作与权限](console.md#ai-告警助手)

## 容量测试

先用 `make image` 构建镜像。`scripts/test-capacity.sh` 在隔离的 Compose 项目中创建五个租户，建立真实 MQTT 连接，核对 PostgreSQL 收件、TDengine 测点和命令回执，结束后清理容器及数据卷。默认分阶段加压，`-mixed` 同时运行三种负载，可选 10 秒至 24 小时。下例为一万连接，合计每秒 100 条遥测、20 条命令和 1 个并发状态查询客户端。

```sh
CAPACITY_PARTITIONS=6 CAPACITY_WORKERS=2 scripts/test-capacity.sh \
  -devices=10000 -mixed=1h -telemetry=100 -commands=20 -api=1 -reconnect
```

每个窗口最多发送 30 秒，停下来核对后再继续。`active_s` 统计计划发送时长，`wall_s` 包含核对时间。达不到目标速率、遥测或命令完成 P95 超过 2 秒、状态读取 P95 超过 1 秒都会终止混合测试。与[数据库基准](../CONTRIBUTING.md#console-and-database-regression-tests)分开运行，避免争用资源。

## 死信重放

1. 根据告警确定失败阶段，用 `-dry-run` 检查记录。该操作保留 Kafka 消费位点。

   ```sh
   kubectl exec -n iot deploy/device-worker -- /usr/local/bin/dlq-replay \
     -brokers '<bootstrap>:9092' -stage '<stage>' -dry-run
   ```

2. 先修复根因。重放可能触发仍在待发状态的命令，操作前核对设备。ACK 阶段的重放只补写回执。
3. 使用相同的 `-stage`，指定 `-limit` 分批运行 `dlq-replay`，查看结果并再次用 dry run 核对是否仍有待处理消息。在 Kafka 死信保留期内完成恢复，沿用各阶段的重放消费组。

## 从源码运行单个服务

启动所需依赖后，参照 [`.env.example`](../.env.example) 设置连接地址、凭据与开发参数。需要控制台时先执行 `make web-build`。在每个终端导出已配置的环境变量，每个终端执行下面的一行。同一主机上的 HTTP 服务使用独立端口。

```sh
go run ./cmd/iot-core
LISTEN_ADDR=127.0.0.1:8080 go run ./cmd/management-api
LISTEN_ADDR=127.0.0.1:8081 go run ./cmd/telemetry-ingestor
LISTEN_ADDR=127.0.0.1:8082 go run ./cmd/device-worker
```

本地按示例设置 `EMQX_CLIENT_ID_SUFFIX=local`。Core 按完整 MQTT 客户端 ID 识别接入与 Worker 的服务身份。启动多个同类实例时，每个实例使用独立后缀。

使用 `make fmt-check` 和 `make test` 运行开发检查。将 `IOT_POSTGRES_TEST_DSN` 指向独立测试数据库可启用 PostgreSQL 集成测试，测试自行创建和清理 schema。
