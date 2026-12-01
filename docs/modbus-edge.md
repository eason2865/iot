# Modbus TCP 边缘采集器

每个 `modbus-edge` 进程对应现场的一台设备。安装人员配置可访问的 Modbus TCP 地址及该设备在平台上的身份。Core 保存设备的产品、单元号与测点寄存器映射。每轮采集先读取当前配置，读取成功后通过设备专属 MQTT 主题发布一条 QoS 1 遥测。曲线、阈值规则和恢复使用物模型里的同一个测点名称。

| 环境变量 | 含义与示例 |
| --- | --- |
| `EDGE_API_URL` | 管理网关根地址，如 `https://iot.example.com` |
| `EDGE_MQTT_URL` | 带端口的 MQTT Broker 地址，如 `ssl://mqtt.example.com:8883` |
| `EDGE_TENANT_ID` / `EDGE_DEVICE_ID` | 已注册设备的租户和设备 ID |
| `EDGE_DEVICE_SECRET` | 由现场凭据管理工具注入的独立设备密钥 |
| `MODBUS_ENDPOINT` | 现场设备的 TCP 地址，如 `192.168.1.30:502` |
| `EDGE_POLL_INTERVAL` | 每次采集完成到下次开始的间隔，默认 `30s`，支持 `1s` 到 `24h` |

配置好环境后，使用 `go run ./cmd/modbus-edge -once` 做单次验收。它在收到 MQTT PUBACK 后成功退出，入库结果可从对应设备的历史曲线核对。去掉 `-once` 即可持续运行。标准应用镜像也包含 `/usr/local/bin/modbus-edge`，在可达现场设备的主机运行即可。回环联调支持 `http://127.0.0.1:18080` 和 `tcp://127.0.0.1:1883`。

寄存器地址从 **0** 开始，`holding` 使用 FC03，`input` 使用 FC04。每条映射读取一个 16 位寄存器，按 `uint16` 或 `int16` 解码并乘以 `scale`。例如设备手册定义首个保持寄存器为 0.1% SOC，配置 `address: 0` 和 `scale: 0.1` 后，原始值 825 上报为 `soc: 82.5`。寄存器和量程以设备手册为准。[Modbus TCP 实现指南](https://www.modbus.org/docs/Modbus_Messaging_Implementation_Guide_V1_0b.pdf)

Core 拒绝凭据、接入配置读取失败或本轮任一寄存器异常时，采集器跳过该次上报。单轮读取超时为 5 秒。连续模式会记录错误并在下一轮重试，断线期间的样本没有现场缓存。第一版只读取遥测。
