# OTA 固件升级

「设备工作台 → OTA 固件升级」包含固件、发布批次和逐台结果。查看需 `ota:view`。在[精细授权](console.md#自定义角色与精细授权)中，可分别授予固件上传和登记、创建任务、暂停、继续、取消权限。使用快捷授权时，操作需同时勾选设备管理和业务写入。设备详情的「固件状态」展示实际运行版本和最近任务的目标版本、状态。点击「查看发布任务」可直接核对批次和逐台结果。

车联网终端（`connected-vehicle`）和储能系统（`energy-storage`）的内置物模型已启用 OTA。虚拟电厂聚合资源默认关闭。每个任务发布一份签名清单，各产品和硬件型号分别建任务，可并行发布。

## 接入新的可升级产品

1. 在「设备工作台 → 产品物模型」填写产品 ID、名称和测点，勾选「支持 OTA 固件升级」并发布。例如，使用 `field-gateway` 发布现场网关模型。通过 API 发布时设置 `"supportsOta": true`，省略时默认关闭。
2. 按下文「准备固件」为租户和该产品配置发布公钥，更新 Core 配置并重启。用同一产品 ID 注册终端。设备按注册时绑定的物模型版本判断 OTA 能力。后续版本即使更改勾选状态，已注册设备仍按原版本执行。
3. 让终端按下文协议上报硬件型号和运行中的固件版本。以 `depot/field-gateway/H1/2.0/gateway.bin` 为例，上传文件后用该产品的私钥签名，在控制台登记并选择匹配设备分批发布。

物模型版本决定设备具备哪些能力。固件清单中的来源版本、目标版本指终端软件的实际版本。只有支持下列设备协议、主动登记硬件与实际版本的终端才可选。通过 Modbus 读取测点的设备需要另外接入支持升级的网关身份。整车 ECU 的刷写顺序、站内 PCS/BMS 的联动和实际写入引导分区由对应厂家适配。

## 本地 S3 固件仓库

执行 `make ota-local` 启动 SeaweedFS 和 HTTPS 代理。脚本使用 Docker Compose、Go 和 OpenSSL 生成本地凭据与测试 CA，复用 `monitoring/ota/local/` 和持久卷。`make ota-local-stop` 停容器并保留数据。首次启动默认创建固件桶 `iot-firmware` 和归档桶 `iot-telemetry-archive`。如需自定义，先运行 `scripts/prepare-local-ota.sh`，在 `monitoring/ota/local/s3.env` 中分别设置 `S3_FIRMWARE_BUCKET` 和 `S3_ARCHIVE_BUCKET`，再运行 `make ota-local`。已有的 `s3.env` 需要补齐这两个变量。本地代理的 `/firmware/` 路径用于下载，固件桶不能命名为 `firmware`。

在宿主机启动管理网关前执行以下命令，并按下一节为网关和 Core 配置相同的 `OTA_SIGNING_KEYS`。浏览器和模拟终端需要信任 `monitoring/ota/local/ca.pem`。下载链接示例为 `https://localhost:18443/firmware/depot/connected-vehicle/TBOX-A/1.1/gateway.bin`。本地代理仅绑定回环，接受 GET、HEAD 和 Range，不能直接作为生产下载入口。

```sh
set -a
. monitoring/ota/local/s3.env
set +a
```

## 生产环境的 S3 配置

提前创建两个私有桶，按环境和用途分别授权。部署时配置 `ota.bucket`（`S3_FIRMWARE_BUCKET`）和 `archive.bucket`（`S3_ARCHIVE_BUCKET`）。直接运行时只需给进程提供它使用的桶名。归档使用独立凭据，见[生产部署](production-deployment.zh-CN.md)。

| 固件发布方式 | Helm 配置 | 网关所需权限 |
| --- | --- | --- |
| 发布系统先用 SDK 上传，控制台只登记签名清单 | 设置 `ota.downloadOrigin`，留空 `ota.uploadOrigin` | 读取固件对象 |
| 控制台同时上传固件和登记清单 | 设置 `ota.downloadOrigin` 和 `ota.uploadOrigin` | 读取固件对象、仅在对象不存在时创建 |

两种方式都要配置 `ota.signingKeys` 和 `ota.existingSecret`。Secret 中用 `S3_ENDPOINT`、`S3_REGION` 指向支持路径式访问的 S3 服务。`ota.auth=static` 时提供 `S3_ACCESS_KEY`、`S3_SECRET_KEY`，临时凭据还需 `S3_SESSION_TOKEN`。使用 AWS 工作负载身份时设置 `ota.auth=aws`（进程变量 `S3_AUTH=aws`），指定 HTTPS 端点和区域，移除静态密钥，向管理网关的 ServiceAccount 授予固件读取和所需的上传权限。下载源使用稳定的 HTTPS 地址，下载入口单独验证终端身份。浏览器上传代理须保留签名中的 Host、路径、查询串和请求头。

登记最大 4 GiB 的固件时，网关从 S3 流式回读并计算 SHA-256，校验限时 240 秒，HTTP 响应写入期限为 300 秒。校验期间浏览器可能收不到任何字节。请为控制台入口和中间代理预留至少 310 秒，单独核对上传源的大小和超时限制。若 S3 回读本身超过 240 秒，需先排查对象存储吞吐和网络延迟。

例如，清单 URL 为 `https://firmware.example.org/firmware/depot/connected-vehicle/TBOX-A/1.1/gateway.bin` 时，发布系统将文件写入固件桶，键为 `depot/connected-vehicle/TBOX-A/1.1/gateway.bin`。网关按此键回读并核对大小与 SHA-256，校验失败时拒绝登记。两个源都留空时，平台只验证清单，不从 S3 回读固件。

### Amazon S3 中国区

北京（`cn-north-1`）和宁夏（`cn-northwest-1`）使用对应区域的 S3 端点和签名区域。共享命名空间的通用桶名须在 `aws-cn` 分区内跨账号、跨区域唯一，建议加入客户、环境和随机后缀。[通用存储桶命名规则](https://docs.amazonaws.cn/AmazonS3/latest/userguide/bucketnamingrules.html)

AWS 中国区要求资源所有者具备有效 ICP 许可才能使用预签名 URL。未确认前，留空 `ota.uploadOrigin`，由发布系统通过带 SigV4 授权头的 SDK 请求上传。网关不开放预签名接口，登记时仍按下载源配置回读固件。遥测归档使用服务端 SDK 签名请求。对外下载服务还需单独核实适用要求。[AWS 中国区 S3 功能差异](https://docs.amazonaws.cn/en_us/aws/latest/userguide/s3.html)

## 准备固件

1. [统一初始化](../db/init.sql)已包含 OTA 表。准备一个终端可经 HTTPS 读取、支持不可变对象的文件仓库。要支持断线续传，启用 HTTP Range。文件仓库可以在设备网络内部，清单内填写长期稳定的读取 URL。
2. 在离线签名环境生成或使用已有的 Ed25519 密钥。按租户和产品为 Core 配置受信任公钥；在设备出厂或受控配置环节预置同一公钥。私钥由发布方保管。下例使用工作目录中的自有固件 `gateway.bin`。
3. 使用签名工具生成清单，字段覆盖产品、硬件型号、源版本、目标版本、文件大小、SHA-256 和读取地址。同一份签名清单可以重复登记。产品、硬件、源版本和目标版本相同，但内容或签名不同，登记返回 HTTP 409。更换签名密钥后再次发布须使用新的目标版本号、文件路径和签名清单。
4. 将固件存入清单中的 HTTPS 地址，在控制台选择清单并登记。如果配置了 `ota.uploadOrigin`，也可在同一表单选择固件。网关校验签名清单并签发有效期 10 分钟的 PUT 地址。浏览器直传后，网关从对象存储读取文件核对大小和 SHA-256，再登记清单。对象存储需要允许控制台源的 CORS PUT、`Content-Type`、`x-amz-checksum-sha256` 和 `If-None-Match`，支持校验和与仅创建新对象。上传成功后才调用登记接口；若登记失败，可修正清单后直接登记已有对象。

```sh
umask 077
openssl genpkey -algorithm Ed25519 -out signing.pem
openssl pkey -in signing.pem -pubout -out public.pem
go run ./cmd/ota-tool public-key -key public.pem
go run ./cmd/ota-tool sign -key signing.pem -tenant depot \
  -product connected-vehicle -hardware TBOX-A -from 1.0 -to 1.1 \
  -image gateway.bin -url https://firmware.example.org/firmware/depot/connected-vehicle/TBOX-A/1.1/gateway.bin > release.json
```

Helm 使用 `ota.signingKeys.<租户>.<产品>` 保存上一步输出的 Base64 公钥，直接运行 Core 时使用同结构的 JSON 环境变量 `OTA_SIGNING_KEYS`。以新公钥替换旧公钥后，旧签名清单不能再创建任务，设备领取时也会再次验签。应先完成在途发布并协调终端信任更新。直接运行管理网关时，上传与下载源使用 `OTA_UPLOAD_ORIGIN` 和 `OTA_DOWNLOAD_ORIGIN`。预签名 PUT 仅传给对象存储，固件正文不经过 Core、Kafka 或业务数据库。

## 发布与暂停

终端先轮询一次并上报真实硬件和运行版本，选择目标固件后，控制台只列出可升级的兼容设备。可按设备 ID 前缀筛选。跨页或更换前缀时，已选设备及顺序会保留在当前发布草稿中，点击「刷新状态」只更新任务。勾选顺序决定分批顺序，例如选中 12 台、每批 5 台，会分成 5、5、2 台。发布前核对完整的已选 ID，筛选条件只影响候选列表。切换固件会清空选择。提交时服务端重新校验设备资格。需要单台试升时，先为试点设备单独创建一个任务。

一次任务最多 500 台。无论是否开启控制台审计，创建请求的 JSON 正文上限均为 192 KiB。收到 HTTP 413 时请缩小批次。同一租户的同一设备只能有一个未结束的升级。

每批所有目标都结束后才开放下一批。失败和超时都计入当前批次的失败次数，达到阈值即暂停。暂停期间设备仍可上报进度和结果。`revision` 用于保护任务控制操作。任务状态变化、批次推进和暂停期间新增的设备结果都会更新版本，运行中的单台设备进度变化不保证更新版本。继续发布时若版本已变化，接口返回 HTTP 409，需刷新并重新确认。已确认的失败不再重复触发同一次暂停。排队和已领取目标都会阻止切换到 Modbus。停用、吊销凭据或退役会关闭该设备的在途升级目标。暂停阻止新的领取。取消会撤销所有排队或尚未领取的目标，已开始的升级仍可完成。暂停与断线期间已开放批次的绝对截止时间继续计时。迟到的回报不能将超时目标改判为成功，设备重新登记时仍可更新其实际运行版本。

暂停期间不再派发新的 `ota.check` 提醒。恢复时，平台重新安排当前批次中仍有效且尚未下发的通知。若通知命令已经过期或耗尽派发次数，平台会创建新命令。已进入 MQTT 投递的命令保留原有回执处理流程。恢复不会延长批次截止时间。

设备永久退役时，平台在同一事务内结束其 OTA 目标。未开放批次的目标取消；已开放的目标计为失败，当批达到失败阈值即暂停，其余情况按原策略推进。已领取任务或正在安装的设备标记为无法确认安装结果，实际固件状态需现场核实。含退役取消目标的任务结束时记录为 `completed_with_failures`。

## 厂家设备端接入

所有设备接口使用 HTTPS 和现有设备凭据，HTTP Basic 用户名为租户 ID、密码为该设备的密钥。请求前缀为 `/device-api/v1/tenants/{tenant}/devices/{device}/ota`。

1. 开机、重连、定期轮询或收到 MQTT `ota.check` 通知时，向 `POST /poll` 发送 `{"hardware":"TBOX-A","version":"1.0"}`。返回空 `jobId` 表示当前没有可领取任务。只有当前批次可领取，重复轮询返回同一任务。普通命令通道的 ACK 表示已受理这次检查。
2. 保存返回的 `jobId`、`firmware` 和 `deadline` 到非易失存储。终端用预置公钥验签、比对本机产品和硬件及实际源版本，再下载并校验长度和 SHA-256。Linux 端可以使用镜像附带的 `ota-tool stage`，把响应的 `firmware` 对象保存为 `manifest.json` 后执行下例。网络中断可再次运行；只有校验通过的文件才以 `.bin` 发布到暂存目录。

   ```sh
   ota-tool stage -tenant depot -product connected-vehicle -hardware TBOX-A \
     -from 1.0 -key /etc/ota/public.pem -manifest manifest.json -dir /var/lib/ota
   ```

3. 设备侧在截止时间前重新核对安装条件。车载终端由厂商适配器确认停车、电源等条件；储能终端由适配器确认维护窗口、设备状态和现场联锁。确认后向 `POST /jobs/{jobId}/report` 发送 `{"status":"installing","installReady":true}`，若请求在服务端等待期间超过截止时间，接口返回 HTTP 409。仅在收到成功回执且本地确认仍处于安装窗口时，才调用厂商安装程序。设备需要持久化本地安装步骤，同一任务重复送达或重启后可以继续，避免重复刷写。
4. 重启后读取实际运行版本并执行厂商自检。通过后报告 `{"status":"succeeded","runningVersion":"1.1","selfTestPassed":true}`。下载失败、验签失败、自检失败或已回滚时报告 `{"status":"failed","detail":"原因"}`。具备双分区或恢复模式的设备由引导程序负责恢复可运行版本。凭据校验、设备身份和任务阶段均由 Core 检查。

MQTT 离线不会丢失数据库中的任务。Core 会向已开放批次排入幂等检查命令；设备定期 HTTPS 轮询也能发现任务。每批设备从批次激活时开始共用同一截止时间，等待上线、下载、安装和启动验证均计入时限。

Core 每次领取最多 32 个通知，最多并行创建 4 条检查命令，满批后继续领取。失败的通知 10 秒后可重试，批次超时单独扫描。Grafana 的业务积压面板中，`ota_notify` 表示已开放且仍待创建检查命令的设备数，等待时长从批次激活时算起。`iot_ota_notification_failures_total` 统计命令创建失败次数。检查命令创建成功后，仍需依据设备回报判断升级结果。

每个升级目标最多关联一条检查命令。暂停期间不下发新的检查通知。任务取消、目标超时或设备主动领取任务时，平台同步撤销未投递的关联命令。已取得投递租约的命令仍可接收回执，平台不再重试。

## 控制台 API

在 `/console/api/tenants/{tenant}/fleet/ota` 下：

| 操作 | 方法与资源 |
| --- | --- |
| 登记签名清单、读取固件目录 | POST / GET `/firmware` |
| 读取已登记 OTA 能力的设备 | GET `/inventory`。可传 `firmwareId` 筛选产品、硬件、源版本匹配且无在途任务的设备，用 `devicePrefix` 匹配设备 ID 开头。每页至多 50 台，将 `next` 作为 `after` 续查，更改筛选条件时清空游标。 |
| 创建任务、读取任务目录 | POST / GET `/jobs` |
| 获取批次与逐台状态 | GET `/jobs/{id}` |
| 暂停、继续、取消 | POST `/jobs/{id}/control` |

创建时提交 `id`（客户端生成的 UUID）、`firmwareId`、有序 `devices`、`batchSize`、`failureLimit` 和 `batchTimeoutMinutes`。相同任务 ID 和参数可安全重试，冲突返回 HTTP 409。控制操作提交 `action`（pause / resume / cancel）和详情中的 `revision`。目录每页最多 50 项，下一页将返回的 `next` 作为 `after` 传回。单设备固件信息位于 `GET /console/api/tenants/{tenant}/fleet/devices/{device}/firmware`。
