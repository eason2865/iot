# 设备运维控制台

控制台位于 management-api 的 `/console/`。前端在 `web/` 独立开发，Vite 构建的静态文件随 Go 网关发布。页面显示按租户隔离的设备、最近上报、遥测、命令和执行结果。用户可以下发命令，或在命令详情中按需调用 ops-agent。

## 配置人员访问

此版本使用独立的人员账号和随机访问密钥。每人生成一个密钥，通过团队的凭据管理工具交给本人。在服务端只保存个人密钥的 SHA-256 十六进制摘要。所有网关副本使用同一份配置。以下命令生成一组材料，输出的个人密钥和签名密钥均需保密。

```sh
person_key=$(openssl rand -hex 32)
printf '%s' "$person_key" | openssl dgst -sha256
openssl rand -hex 32  # sessionKey
```

将配置保存为权限 0600 的本地 JSON 文件，放在 Git 工作区外。替换以下占位值：

```json
{
  "sessionKey": "<随机会话签名密钥>",
  "users": {
    "operator": {
      "keyHash": "<个人密钥摘要>",
      "tenants": {"factory": {"write": true, "diagnose": true}}
    }
  },
  "tenants": {
    "factory": {
      "management": "<已登记到 factory 的管理 API 租户令牌>",
      "operator": "<ops-agent 为 factory 配置的 operatorToken>"
    }
  },
  "grafanaURL": "https://grafana.example.org"
}
```

- 在 management-api 的 `MANAGEMENT_API_TOKENS` 中登记 `{"<租户令牌>":"factory"}`。维护已有映射时合并新条目。控制台会在启动时检查令牌所属租户。
- 用户被授予某租户即有查看权限。`write` 控制下发命令，`diagnose` 控制调用诊断。只读账号可将两项设为 false。仅启用设备查询时可省略 `operator`。`grafanaURL` 可省略；配置后侧栏提供链接，Grafana 自行鉴权。
- 启用诊断时配置已有的 ops-agent 和 management-api 单命令读取凭据。网关默认访问 `http://ops-agent:8084`，也可通过 `CONSOLE_AGENT_URL` 指定。模型、Prometheus 或 Tempo 的可用性在诊断页分别显示。
- 会话有效期八小时，通过 HttpOnly、SameSite=Strict Cookie 传递。对外发布时使用 HTTPS；本机环回地址可用 HTTP。修改 Secret 后滚动更新全部网关副本。移除账号、轮换个人密钥摘要或会话签名密钥，会使对应旧会话失效。下发操作在网关日志中记录人员、租户、设备、命令 ID 和 HTTP 状态。

## 构建和部署

使用 Node.js 24、pnpm 11.25.0 和项目规定的 Go 工具链。`make build` 会先安装锁定的前端依赖，进行 TypeScript 检查并构建，再将页面嵌入网关二进制。直接使用 `go run ./cmd/management-api` 时，先运行 `make web-build`。

```sh
make build
docker build -t iot-app:3.3 .
kubectl -n iot create secret generic iot-console --from-file=CONSOLE_CONFIG=/path/to/console.json
```

将镜像导入本地节点或推送到集群可访问的仓库，在当前部署 values 中增加 `console.existingSecret: iot-console`，保留原环境参数执行 Helm 升级。该 Secret 只挂到 management-api。单机运行可直接设置进程的 `CONSOLE_CONFIG` 环境变量。

本地网关转发到 18080 后，在浏览器打开 `http://localhost:18080/console/`。使用配置中的人员账号和个人访问密钥登录。前端开发可在 `web/` 执行 `pnpm install --frozen-lockfile` 和 `pnpm dev`，打开 Vite 输出的地址加 `/console/`；开发服务器将控制台 API 请求转发至本机 18080。
