# OTA 固件升级

「设备工作台 → OTA 固件升级」包含固件、发布批次和逐台结果。具备租户读取权限可以查看，登记固件和控制发布同时需要该租户的设备注册权限及写权限。设备详情的「固件状态」展示实际运行版本和最近任务的目标版本、状态。点击「查看发布任务」可直接核对批次和逐台结果。

车联网终端（`connected-vehicle`）和储能系统（`energy-storage`）的内置物模型已启用 OTA。虚拟电厂聚合资源默认关闭。每个任务发布一份签名清单，各产品和硬件型号分别建任务，可并行发布。

## 接入新的可升级产品

1. 在「设备工作台 → 产品物模型」填写产品 ID、名称和测点，勾选「支持 OTA 固件升级」并发布。例如，使用 `field-gateway` 发布现场网关模型。通过 API 发布时设置 `"supportsOta": true`，省略时默认关闭。
2. 按下文「准备固件」为租户和该产品配置发布公钥，更新 Core 配置并重启。用同一产品 ID 注册终端。设备按注册时绑定的物模型版本判断 OTA 能力。后续版本即使更改勾选状态，已注册设备仍按原版本执行。
3. 让终端按下文协议上报硬件型号和运行中的固件版本。以 `depot/field-gateway/H1/2.0/gateway.bin` 为例，上传文件后用该产品的私钥签名，在控制台登记并选择匹配设备分批发布。

物模型版本决定设备具备哪些能力。固件清单中的来源版本、目标版本指终端软件的实际版本。只有支持下列设备协议、主动登记硬件与实际版本的终端才可选。通过 Modbus 读取测点的设备需要另外接入支持升级的网关身份。整车 ECU 的刷写顺序、站内 PCS/BMS 的联动和实际写入引导分区由对应厂家适配。

## 本地 JFrog 固件仓库

本地发布路径为「CI 或发布人员上传二进制 → Artifactory → HTTPS 只读下载入口 → 模拟终端」。控制台登记签名清单，通过管理网关和 Core 管理分批任务。各产品共享 `iot-firmware-release` Generic 仓库。每个发布文件拥有一个固定地址。应用镜像自带的 `ota-tool` 是按需执行的命令行工具，发布方用它签名，Linux 终端用它下载并验签。

| 数据 | 保存位置 |
| --- | --- |
| 固件二进制、Artifactory 配置及密钥 | Docker 持久卷 `artifactory-data` |
| 制品索引、用户及授权 | 现有 PostgreSQL 实例中的 `artifactory` 库，专用账号 `artifactory` |
| OTA 清单、设备版本、批次和逐台结果 | IoT 业务数据库 |
| 固件签名私钥 | 发布方保管，设备和 Core 只配置公钥 |

从仓库根目录执行。需要 Docker Compose、Python 3、OpenSSL 3 和现有 PostgreSQL 的 Compose 配置，此次 ARM64 验收拉取的 JFrog 镜像压缩后约 1.9 GB，请为首次下载和启动预留时间。凭据和模拟终端的本地 CA 生成在 `monitoring/ota/local/`，目录已在 Git 中忽略。重复运行准备脚本会复用已有凭据。若现有 PostgreSQL 使用自定义的 POSTGRES_USER、POSTGRES_PASSWORD 或 POSTGRES_DB，执行 Compose 前在当前终端导出相同的值。

```sh
make ota-local
```

本地管理入口为 `http://127.0.0.1:18082/ui/`，下载入口为 `https://localhost:18443/firmware/`。管理员使用准备脚本为本实例生成的 `JF_ADMIN_PASSWORD`。两个端口都绑定宿主机环回地址。模拟终端容器加入同一 Compose 网络时使用 `https://ota-download:8443/firmware/`；从签名开始到实际下载始终使用同一个终端可达地址。附带的测试证书涵盖这些名称，本地 CA 公钥文件为 `monitoring/ota/local/ca.pem`。

首次启动后，用 `admin` 登录管理页，完成一次仓库授权。

1. `make ota-local` 自动创建 Generic 类型的 Local 仓库 `iot-firmware-release`。在 **Administration → Repositories** 可查看。检查匿名用户没有该仓库的读取权限。
2. 在 **User Management → Users** 创建 `ota-reader` 和 `ota-publisher` 两个普通账号。密码分别使用 `compose.env` 中的 `JF_READER_PASSWORD` 和 `JF_PUBLISHER_PASSWORD`。取消默认的 `readers` 组，避免通过组继承其他仓库的权限。
3. 在 **User Management → Permissions → New Permission** 中选择这个仓库。在 Users 步骤为 `ota-reader` 勾选 Read，为 `ota-publisher` 勾选 Read 和 Deploy/Cache。两个账号的 Delete/Overwrite 均留空。代理使用只读账号回源，设备只需信任本地 CA。
4. 发布方使用以下命令上传与签名清单匹配的原始二进制。curl 会提示输入发布密码。相同路径再次上传不同内容会返回 HTTP 403，修订固件时使用新版本号和新路径。

```sh
path=depot/connected-vehicle/TBOX-A/1.1.0/gateway.bin
curl --fail --user ota-publisher --upload-file gateway.bin \
  "http://127.0.0.1:18082/artifactory/iot-firmware-release/$path"
curl --fail --cacert monitoring/ota/local/ca.pem --range 0-63 \
  "https://localhost:18443/firmware/$path" -o first-64-bytes.bin
```

在 Artifactory 的 **Artifacts** 页面可以核对路径、发布账号和 SHA-256。图中的 File URL 是仓库管理地址，签名清单使用设备可访问的 HTTPS 下载地址。

![本地 JFrog 中的车载固件、发布账号、储能目录和文件信息](images/firmware-repository.webp)

储能文件示例为 `depot/energy-storage/EMS-GW/2.1.0/gateway.bin`。在后面的签名命令中填入相应的 HTTPS 下载地址，在「设备工作台 → OTA 固件升级」上传生成的 JSON。Linux 模拟终端可通过 `SSL_CERT_FILE=/path/to/ca.pem` 信任该测试 CA，然后执行 `ota-tool stage`。现场部署应使用设备信任的证书和专属域名；逐台鉴权的项目还需接入下载授权。

停止本次固件服务可执行 `make ota-local-stop`。重建 Artifactory 容器会重新连接原数据库和数据卷。备份时同时保存 Artifactory 元数据库、数据卷及其中的加密密钥，签名密钥由发布方另行备份。

## 准备固件

1. 使用 `migrate` 初始化 OTA 表。Core 和管理网关沿用现有服务。准备一个终端可经 HTTPS 读取、支持不可变对象的文件仓库。要支持断线续传，启用 HTTP Range。文件仓库可以在设备网络内部，清单内填写长期稳定的读取 URL。
2. 在离线签名环境生成或使用已有的 Ed25519 密钥。按租户和产品为 Core 配置受信任公钥；在设备出厂或受控配置环节预置同一公钥。私钥由发布方保管。下例使用工作目录中的自有固件 `gateway.bin`。
3. 使用签名工具生成清单，字段覆盖产品、硬件型号、源版本、目标版本、文件大小、SHA-256 和读取地址。同一份签名清单可以重复登记。产品、硬件、源版本和目标版本相同，但内容或签名不同，登记返回 HTTP 409。更换签名密钥后再次发布须使用新的目标版本号、文件路径和签名清单。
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

终端先轮询一次并上报真实硬件和运行版本，再选择匹配的固件和设备。跨页勾选的设备及顺序会保留在当前发布草稿中，点击「刷新状态」只更新任务。勾选顺序决定分批顺序，例如选中 12 台、每批 5 台，会分成 5、5、2 台。需要单台试升时，先为试点设备单独创建一个任务。一次任务最多 500 台，创建请求上限 192 KiB。收到 HTTP 413 时请缩小批次。同一租户的同一设备只能有一个未结束的升级。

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
| 读取已登记 OTA 能力的设备 | GET `/inventory` |
| 创建任务、读取任务目录 | POST / GET `/jobs` |
| 获取批次与逐台状态 | GET `/jobs/{id}` |
| 暂停、继续、取消 | POST `/jobs/{id}/control` |

创建时提交 `id`（客户端生成的 UUID）、`firmwareId`、有序 `devices`、`batchSize`、`failureLimit` 和 `batchTimeoutMinutes`。相同任务 ID 和参数可安全重试，冲突返回 HTTP 409。控制操作提交 `action`（pause / resume / cancel）和详情中的 `revision`。目录每页最多 50 项，下一页将返回的 `next` 作为 `after` 传回。单设备固件信息位于 `GET /console/api/tenants/{tenant}/fleet/devices/{device}/firmware`。
