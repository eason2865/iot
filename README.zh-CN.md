# IoT Platform

[English](README.md) | 简体中文

IoT Platform 是一个开源、多租户的通用物联网平台。它把现场设备接入、遥测采集、状态查询、命令下发和运维诊断集中在同一个平台中，提供 Vue 控制台和 REST API。

接入仪表、传感器或工业设备后，可以查看设备状态和上报数据，跟踪命令的下发与执行结果。储能和虚拟电厂是内置应用示例，带有预置产品物模型和专属站点视图，和其他设备共用租户、接入和消息链路。

[平台特点](#平台特点) · [控制台](#控制台) · [服务架构](#服务架构) · [快速开始](#快速开始) · [文档](#文档)

## 平台特点

| 能力 | 平台提供什么 |
| --- | --- |
| **跨地区部署** | 控制台和项目介绍站支持中英文切换及浅色、深色主题。车辆日报和测点预测按站点当地日期计算，支持夏令时切换。[区域部署配置](docs/production-deployment.zh-CN.md#区域部署)提供托管 Kafka 和 S3 工作负载身份接入示例。 |
| **多租户隔离与授权审计** | 每台 MQTT 设备使用独立凭据，主题权限限定到所属租户和设备。控制台按租户控制菜单和操作按钮。启用持久化人员目录后，可[配置自定义角色与单项权限](docs/console.md#自定义角色与精细授权)，并审计授权变更。 |
| **MQTT 直连与工业边缘采集** | 原生 MQTT 设备接入 EMQX。只读 Modbus TCP 采集器可配置寄存器映射，断网时用缓存配置继续采样并落盘，恢复后按原采样时间补传。 |
| **可恢复的遥测链路** | PostgreSQL 收件记录与 Kafka 解耦接收和处理，Worker 能补写未完成的时序数据。失败消息可从死信队列检查和按阶段重放。历史补传进入历史查询，跳过当前状态和实时告警更新。 |
| **有回执的设备命令** | 控制台和 REST API 支持下发有效期与幂等重试。命令中心区分下发失败、设备执行失败、过期和超时，迟到的回执与原状态一起展示。 |
| **可观测性与 AI 运维** | Prometheus 提供指标，Grafana 提供看板和告警，OpenTelemetry 记录采样链路。可选的只读运维 Agent 可以诊断命令，在收到支持的 Grafana 告警后自动取证。值班人员可以在会话里查告警窗口的 Pod 日志、死信、命令状态和设备影子。值班人员确认后，管理网关逐项校验当前租户的操作权限，再下发物模型指令、修改 MQTT 设备采样周期或重放所选死信。 |
| **可发布的产品物模型** | 租户可发布模型版本，定义数值测点、单位、有效范围，以及设备指令和参数约束。已绑定模型的设备共用测点曲线、CSV 导出、阈值及离线告警，MQTT 设备支持采样周期影子。 |
| **能源行业示例** | 内置储能和虚拟电厂模型。能源站点视图按测点汇总功率、可用能量和调节容量。 |

使用内置 `connected-vehicle` 注册车载终端后，可以在设备详情查看当日里程、车速、电量、油量与告警。车辆助手复用共享语言模型回答单车数据问题。告警可按配置通过签名 Webhook 发送。[车辆助手使用说明](docs/console.md#车辆助手)

产品物模型可启用 OTA，车联网与储能内置模型默认支持。平台按硬件与固件版本匹配设备，分批升级，达到失败阈值自动暂停。[OTA 固件升级与设备接入](docs/ota.md) 本地可用 SeaweedFS 分桶存放固件和遥测归档。[本地启动步骤](docs/local-development.zh-CN.md#本地固件仓库)

## 控制台

每个控制台账号都必须填写唯一邮箱。登录页支持账号登录和 [OIDC 统一登录](docs/console.md#oidc-统一登录)。统一登录按身份提供方已验证的邮箱匹配账号。启用持久化人员目录后，新邮箱首次登录时自动建档。

通过 `/console/` 进入租户工作台，可以查看设备详情、诊断命令、检查服务抓取状态，或在 AI 告警助手中追问单条告警。启用持久化人员管理后，获授权的人员可管理账号、分配角色和查询审计记录。

![租户工作台，显示设备数量、遥测趋势、最近命令和服务抓取状态](docs/images/console/overview.webp)

[查看页面截图与权限说明](docs/console.md#控制台截图) · [查看告警会话](docs/console.md#ai-告警助手会话)

## 服务架构

![IoT 平台的服务部署总图，展示现场设备、应用服务、消息与存储组件和可观测系统](docs/images/architecture.zh-CN.svg)

- **管理与控制。** `management-api` 使用 Kratos v3 HTTP 提供 Vue 控制台和 REST API，通过 Kratos gRPC 调用 `iot-core`，处理租户、设备和命令创建等操作。
- **设备数据。** `telemetry-ingestor` 从 EMQX 接收 MQTT 遥测。`device-worker` 消费 Kafka 事件，写入 TDengine，并处理 MQTT 命令及回执。PostgreSQL 按收件月份分区，独立保存去重回执和分钟计数。Core 从 TDengine 读取物模型测点，用于曲线、CSV、预测和车辆日报。可选 S3 归档在回读校验通过后清理在线原文。
- **设备回执。** Worker 将执行结果写入 PostgreSQL 后，才通过 EMQX 向设备发送 `ack-receipt`。设备在收到业务回执前保留结果并重试。MQTT PUBACK 和死信记录均不能代替业务回执。
- **固件分发。** 控制台向管理网关申请预签名地址，浏览器直接 PUT 到 S3。网关回读固件并校验大小和 SHA-256，Core 验签并保存元数据。设备通过 HTTPS 下载入口或 CDN 获取固件。
- **运维诊断。** 可选的 `ops-agent` 经网关读取命令状态，从 Prometheus 和 Tempo 获取指标与链路证据。模型可自部署或使用云端服务，通过兼容 Chat Completions 的 API 接入。

业务、控制台和告警队列使用同一个 PostgreSQL 数据库，运行账号分别授权。本地 Compose 首次启动时自动执行[初始化 SQL](db/init.sql)。

[Helm Chart](charts/iot) 部署应用服务。EMQX、Kafka、PostgreSQL、TDengine 和监控组件单独管理，Modbus 采集器运行在设备现场。

服务内部的依赖关系见[代码结构图](CONTEXT.md#code-dependencies)。

### 运行链路图

![遥测接入、命令投递、控制台诊断、平台告警分析与设备业务告警的运行链路](docs/images/platform-flows.zh-CN.svg)

| 要接收什么 | 谁发送 | 在哪里配置 |
| --- | --- | --- |
| 平台原始告警，例如管理 API 持续返回 5xx | Grafana 在规则触发或恢复时通知值班人员 | [Grafana 联系人](docs/production-deployment.zh-CN.md#grafana-自动告警分析)，可选钉钉、企业微信、邮件、Slack、Teams 或 Webhook |
| AI 分析报告，例如上述 5xx 对应的服务指标和错误链路 | Agent 保存报告供控制台查看，可同时直发钉钉和投递 HTTPS 通知网关 | [Agent 报告投递](docs/production-deployment.zh-CN.md#报告-webhook)，飞书等目的地由接收网关配置 |
| 设备业务告警，例如车辆超速或设备离线 | Worker 推送触发、恢复，以及因设备退役或规则替换而关闭的事件。租户值班人员可在控制台查看投递失败的事件，有补发权限时可按原事件 ID 补发 | [设备告警 Webhook](docs/console.md#业务告警和-webhook)，使用签名 HTTPS 请求 |

### 命令下发与回执时序图

![命令从创建、派发到设备回执或超时，以及诊断查询的时序](docs/images/command-cycle.zh-CN.svg)

## 快速开始

按[本地部署指南](docs/local-development.zh-CN.md)启动 Docker 依赖，在 Kubernetes 中部署 EMQX 和业务服务，再打开控制台。指南包含人员账号、Grafana 和模拟设备的配置步骤。

| 操作 | 入口 |
| --- | --- |
| 检查网关就绪状态 | `curl -fsS http://127.0.0.1:18080/readyz` |
| 登录控制台 | 配置人员账号后打开 `http://127.0.0.1:18080/console/` |
| 生成遥测和命令记录 | 按[监控与模拟器说明](docs/local-development.zh-CN.md#监控与模拟器)启动 `demo` |
| [压测指南](docs/load-testing.md) | 万设备最新实测结果、混合负载、重连与 PostgreSQL 基准 |
| 验证端到端链路 | 按[全链路验证步骤](docs/local-development.zh-CN.md#全链路验证)核对遥测、命令回执和故障恢复 |
| 运行开发检查 | `make test` 快速检查，`make test-all` 完整验证，`make test-report` 查看结果。[测试入口](docs/local-development.zh-CN.md#全链路验证) |

## 文档

| 指南 | 内容 |
| --- | --- |
| [本地开发与部署](docs/local-development.zh-CN.md) | Docker Desktop 与 Helm、模拟造流、Grafana 和死信重放 |
| [生产部署](docs/production-deployment.zh-CN.md) | 服务拓扑、TLS、外部依赖、数据库初始化和运维 Agent 配置 |
| [控制台](docs/console.md) | 人员与角色、关键页面截图、命令诊断和设备工作台 |
| [管理 API 契约](docs/api-contract.md) | REST 资源、遥测、命令结果和设备接入配置 |
| [MQTT 消息 Schema](docs/mqtt-envelope.schema.json) · [gRPC 契约](proto/core/v1/) | 设备消息信封及服务接口 |
| [Modbus 边缘采集](docs/modbus-edge.md) · [EMQX 部署](deploy/emqx/README.zh-CN.md) | 现场采集、断网补传与 Broker 部署 |

## 仓库结构

| 目录 | 内容 |
| --- | --- |
| [cmd/](cmd/) · [internal/](internal/) | Go 服务入口、边缘采集器、模拟器、维护工具及其实现 |
| [web/](web/) | Vue 控制台源码，构建产物嵌入管理网关 |
| [db/](db/) · [proto/](proto/) | PostgreSQL 结构与 gRPC 契约 |
| [charts/](charts/) · [deploy/](deploy/) · [monitoring/](monitoring/) | Helm Chart、部署资源和监控配置 |

开发与提交方式见[贡献指南](CONTRIBUTING.md)，漏洞披露见[安全策略](SECURITY.md)，已发布版本见[版本标签](https://github.com/eason2865/iot/tags)。项目采用 [Apache 2.0 许可证](LICENSE)。

[测点预测、储能建议与模型 API 配置](docs/measurement-insights.md)
