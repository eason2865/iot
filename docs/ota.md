# 车载终端和储能终端分批升级

「设备工作台 → 固件升级」包含固件、发布批次和逐台结果。具备租户读取权限可以查看，登记固件和控制发布同时需要该租户的设备注册权限及写权限。设备详情的「终端固件状态」展示实际运行版本和最近升级结果。

本版本支持两个内置产品：`connected-vehicle`（车载终端或车载网关自身）和 `energy-storage`（储能终端或储能网关自身）。每个任务只发布一份签名清单。车辆和储能可以并行发布，两类产品以及不同硬件型号分别建任务。只有支持下列设备协议、主动登记硬件与实际版本的终端才可选。通过 Modbus 读取测点的设备需要另外接入支持升级的网关身份。整车 ECU 的刷写顺序、站内 PCS/BMS 的联动和实际写入引导分区由对应厂家适配。

## 准备固件

1. 使用 `migrate` 初始化 OTA 表。Core 和管理网关沿用现有服务。准备一个终端可经 HTTPS 读取、支持不可变对象的文件仓库。要支持断线续传，启用 HTTP Range。文件仓库可以在设备网络内部，清单内填写长期稳定的读取 URL。
2. 在离线签名环境生成或使用已有的 Ed25519 密钥。按租户和产品为 Core 配置受信任公钥；在设备出厂或受控配置环节预置同一公钥。私钥由发布方保管。下例使用工作目录中的自有固件 `gateway.bin`。
3. 使用签名工具生成清单，字段覆盖产品、硬件型号、源版本、目标版本、文件大小、SHA-256 和读取地址。产品、硬件、源版本和目标版本相同的发布记录不可替换。
4. 将固件存入清单中的 HTTPS 地址，在控制台选择清单并登记。如果配置了 `ota.uploadOrigin`，也可在同一表单选择固件并提交对象存储生成的预签名 PUT 地址。上传地址必须与配置的 HTTPS 源完全匹配，并指向清单对应的对象。对象存储需要允许控制台源的 CORS PUT、`Content-Type`、`x-amz-checksum-sha256` 和 `If-None-Match`，支持校验和与仅创建新对象。上传成功后才调用登记接口；若登记失败，可修正清单后直接登记已有对象。

```sh
umask 077
openssl genpkey -algorithm Ed25519 -out signing.pem
openssl pkey -in signing.pem -pubout -out public.pem
go run ./cmd/ota-tool public-key -key public.pem
go run ./cmd/ota-tool sign -key signing.pem -tenant depot \
  -product connected-vehicle -hardware TBOX-A -from 1.0 -to 1.1 \
  -image gateway.bin -url https://firmware.example.org/depot/tbox-a/1.1.bin > release.json
```

Helm 使用 `ota.signingKeys.<租户>.<产品>` 保存上一步输出的 Base64 公钥，直接运行 Core 时使用同结构的 JSON 环境变量 `OTA_SIGNING_KEYS`。以新公钥替换旧公钥后，旧签名清单不能再创建任务，设备领取时也会再次验签。应先完成在途发布并协调终端信任更新。直接运行管理网关时，对象存储上传源使用 `OTA_UPLOAD_ORIGIN`。预签名 PUT 仅传给对象存储，固件正文不经过 Core、Kafka 或业务数据库。

## 发布与暂停

终端先轮询一次并上报真实硬件和运行版本，再选择匹配的固件和设备。勾选顺序决定分批顺序，例如选中 12 台、每批 5 台，会分成 5、5、2 台。需要单台试升时，先为试点设备单独创建一个任务。一次任务最多 500 台；同一租户的同一设备只能有一个未结束的升级。

每批所有目标都结束后才开放下一批。失败和超时都计入当前批次的失败次数，达到阈值即暂停。操作者可检查详情后显式继续，已确认的失败不再重复触发同一次暂停。暂停阻止新的领取；已领取的升级继续上报。取消会撤销所有排队或尚未领取的目标，已开始的升级仍可完成。暂停与断线期间已开放批次的绝对截止时间继续计时。迟到的回报不能将超时目标改判为成功，设备重新登记时仍可更新其实际运行版本。

## 厂家设备端接入

所有设备接口使用 HTTPS 和现有设备凭据，HTTP Basic 用户名为租户 ID、密码为该设备的密钥。请求前缀为 `/device-api/v1/tenants/{tenant}/devices/{device}/ota`。

1. 开机、重连、定期轮询或收到 MQTT `ota.check` 通知时，向 `POST /poll` 发送 `{"hardware":"TBOX-A","version":"1.0"}`。返回空 `jobId` 表示当前没有可领取任务。只有当前批次可领取，重复轮询返回同一任务。普通命令通道的 ACK 表示已受理这次检查。
2. 保存返回的 `jobId`、`firmware` 和 `deadline` 到非易失存储。终端用预置公钥验签、比对本机产品和硬件及实际源版本，再下载并校验长度和 SHA-256。Linux 端可以使用镜像附带的 `ota-tool stage`，把响应的 `firmware` 对象保存为 `manifest.json` 后执行下例。网络中断可再次运行；只有校验通过的文件才以 `.bin` 发布到暂存目录。

   ```sh
   ota-tool stage -tenant depot -product connected-vehicle -hardware TBOX-A \
     -from 1.0 -key /etc/ota/public.pem -manifest manifest.json -dir /var/lib/ota
   ```

3. 设备侧在截止时间前重新核对安装条件。车载终端由厂商适配器确认停车、电源等条件；储能终端由适配器确认维护窗口、设备状态和现场联锁。确认后向 `POST /jobs/{jobId}/report` 发送 `{"status":"installing","installReady":true}`，收到成功回执后由厂商安装程序执行升级。设备需要持久化本地安装步骤，同一任务重复送达或重启后可以继续，避免重复刷写。
4. 重启后读取实际运行版本并执行厂商自检。通过后报告 `{"status":"succeeded","runningVersion":"1.1","selfTestPassed":true}`。下载失败、验签失败、自检失败或已回滚时报告 `{"status":"failed","detail":"原因"}`。具备双分区或恢复模式的设备由引导程序负责恢复可运行版本。凭据校验、设备身份和任务阶段均由 Core 检查。

MQTT 离线不会丢失数据库中的任务。Core 会向已开放批次排入幂等检查命令；设备定期 HTTPS 轮询也能发现任务。发布超时适用于整个批次，包括等待上线、下载、安装和启动验证。

## 控制台 API

在 `/console/api/tenants/{tenant}/fleet/ota` 下：

| 操作 | 方法与资源 |
| --- | --- |
| 登记签名清单、读取固件目录 | POST / GET `/firmware` |
| 读取已登记 OTA 能力的设备 | GET `/inventory` |
| 创建任务、读取任务目录 | POST / GET `/jobs` |
| 获取批次与逐台状态 | GET `/jobs/{id}` |
| 暂停、继续、取消 | POST `/jobs/{id}/control` |

创建时提交 `id`（客户端生成的 UUID）、`firmwareId`、有序 `devices`、`batchSize`、`failureLimit` 和 `batchTimeoutMinutes`。相同任务 ID 和参数可安全重试，冲突返回 HTTP 409。控制操作提交 `action`（pause / resume / cancel）和详情中的 `revision`。目录每页最多 50 项，下一页将返回的 `next` 作为 `after` 传回。单设备固件信息位于 `GET /console/api/tenants/{tenant}/fleet/devices/{device}/firmware`。
