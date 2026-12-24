# EMQX Kubernetes 部署

[English](README.md) | 简体中文

`cluster.yaml` 是生产 EMQX 长连接集群清单：3 个持久化 Core 节点保存集群状态，2 个无状态 Replicant 节点承接设备连接。客户端应访问 `emqx-listeners.emqx.svc.cluster.local:1883`；Operator 会让该 Service 指向 Replicant 节点。

EMQX 5.9 及以后版本的默认社区许可仅支持单节点。此清单在所有节点从 `emqx-license` Secret 读取集群许可证；未创建该 Secret 时不要应用集群清单。

先安装固定版本的 Operator。在终端设置许可证变量 `EMQX_LICENSE_KEY` 和与 Core 一致的认证令牌 `IOT_CORE_MQTT_AUTH_TOKEN`，准备好两个 Secret 后再部署生产集群。

两套清单均使用 Operator 3.0 提供的 `apps.emqx.io/v3beta1` CRD，配置写入 `spec.config.roots`，Core 和 Replicant 分别通过 PodDisruptionBudget 约束自愿驱逐。应用清单前先安装 CRD。

```bash
curl -fsSL https://github.com/emqx/emqx-operator/releases/download/3.0.0/install.yaml | kubectl apply --server-side=true -f -
kubectl wait --for=condition=Established crd/emqxes.apps.emqx.io --timeout=2m
kubectl create namespace emqx --dry-run=client -o yaml | kubectl apply -f -
IOT_AUTH_CALLBACK_TOKEN="${IOT_CORE_MQTT_AUTH_TOKEN:?}" python3 scripts/emqx-auth-headers.py | \
  kubectl -n emqx create secret generic iot-runtime-secrets --from-file=EMQX_AUTHN_HEADERS_JSON=/dev/stdin
kubectl -n emqx create secret generic emqx-license --from-literal=key="${EMQX_LICENSE_KEY:?}"
kubectl apply -f deploy/emqx/cluster.yaml
kubectl wait --for=condition=Ready emqx/emqx -n emqx --timeout=10m
```

生产清单中监听器和 Dashboard 均为 ClusterIP。为 MQTT TLS 监听器配置匹配域名的证书，通过独立的 TCP 负载均衡仅开放 8883，Dashboard 保持私网访问。确认 [EMQX 授权](https://docs.emqx.com/en/emqx/latest/get-started/deploy/license.html)覆盖集群使用。鉴权回调默认指向 `iot` 命名空间，更换命名空间时同步调整回调 URL，并将 `externalDependencies.emqxNamespace` 设为 Broker 所在命名空间。

## 本地模式

本地使用同一个 Operator、命名空间、Service DNS、PVC 和 listener Service，但应用 [`cluster.local.yaml`](cluster.local.yaml) 的单 Core 节点。默认社区许可只允许该模式，因此它只用于验证连接、共享订阅、重连和发布流程，不提供生产高可用。

首次部署时，先准备认证回调 Secret，再启动 EMQX。应用部署脚本会从 Pod 检查 Broker 是否可达。完整顺序见[本地部署指南](../../docs/local-development.zh-CN.md#启动依赖与应用)。

单节点许可下，滚动更新时如果短暂出现两个 Core，可能报 `SINGLE_NODE_LICENSE`。请安排维护窗口替换该 Core，并保留原 PVC。

Docker Desktop 的 LoadBalancer 为宿主机提供 MQTT 1883 和 Dashboard 18083 入口。Compose 中的模拟器通过内部转发 `k8s-forward-emqx-listeners:1883` 访问同一 Broker。

[运维 Agent](../../docs/production-deployment.zh-CN.md#运维-agent)通过管理 API 和已采样的 MQTT span 排查命令。设备认证、命令投递和 ACK 转发仍由 EMQX 负责。
