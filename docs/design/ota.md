# ota 升级服务设计

| 项目 | 内容 |
|---|---|
| 服务 | `services/ota`（新增），单一部署单元，含 gRPC、消费者、长任务执行者与后台循环 |
| 负责人 | OTA 服务维护团队 |
| 评审人 | 架构组及 command、device、processor、connector、data、product、iam 维护者 |
| 状态 | 设计已确定，2026-12-28。批次 1 交付见[OT-1](../0276-p4-ota-contracts.md)、[OT-2](../0280-p4-ota-signature.md)、[OT-3](../0281-p4-ota-download-limits.md)，服务实现与迁移见后续批次 |
| 日期 | 2026-12-27 |
| 实施阶段 | P4 |
| 关联 ADR | [0062 归属与签名](../adr/0062-ota-ownership-and-signing.md)、[0056 设备请求事件](../adr/0056-device-request-events.md)、[0061 Jobs 引擎](../adr/0061-command-jobs-engine.md)、[0066 配额与用量](../adr/0066-tenant-quota-and-usage.md)、[0067 级联清理](../adr/0067-cascading-purge.md)、[0036 长任务](../adr/0036-long-running-task-framework.md)、[0041 幂等](../adr/0041-state-conditional-update-idempotency.md)、[0037 对象存储](../adr/0037-self-hosted-object-storage.md) |
| 关联改动记录 | [0265 P4 详细设计](../0265-p4-detailed-design.md) |
| 上游设计 | [总体设计](../architecture/platform-design.md) §6 ota，[P4 总览](p4.md)、[共享契约](p4-contracts.md)、[设备接入协议](../protocol/device-protocol-v1.md) 第 8 章 |

## 1. 背景

租户需要把新固件送到成千上万台设备，并知道每台设备是否真的运行了新版本。固件写错会让设备失去联系，远程无法挽回，所以升级必须先在测试设备上验证，再分批放行，出现异常时尽早停下。

设备侧协议第 8 章已经写定版本上报、升级通知、进度上报、升级查询与 MQTT 分片下载。平台侧目前只有占位：`iot_ota` 库、`iot-firmware` 桶、共用口令的 NATS 账号 `ota`、`protocol/topic` 中的 Topic 分类。processor 对版本与进度上报只计数，对 `firmware/get` 与 `file/download` 回 501。

本服务只负责固件领域的事实：升级包、平台签名、每台设备每个模块的当前版本、正在进行的升级，以及由此得出的成功或失败。目标解析、灰度、速率、时间窗口、超时、重试、失败率与暂停由 command 的 Jobs 引擎负责，见 [Jobs](p4-jobs.md)。跨服务的方法、事件、键与权限码以[共享契约](p4-contracts.md)为准，本文只引用。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 升级包可信 | 上传内容与声明的 SHA-256 不一致时拒绝。核对之后不能被替换。签名在另一产品、模块、版本、源版本或大小下验证失败 |
| G2 | 先验证后批量 | 未通过测试设备验证的升级包不能创建批量升级，没有跳过开关 |
| G3 | 结果真实 | 只以设备上报的版本与目标逐字节相等判定成功。烧写后以旧版本重新上线，2 秒内判为失败并回报 |
| G4 | 同一模块同时只有一个升级 | 两个任务并发放行同一设备同一模块，只有一个得到 `READY`，另一个得到 `SKIPPED` 与冲突任务 ID |
| G5 | 重投、乱序、崩溃不改变结论 | 第 13.2 节每个提交点之后杀死进程，最终状态与不杀死时相同 |
| G6 | 没有 HTTPS 能力的设备可以升级 | 1000 台设备经 MQTT 分片下载 1 MiB 升级包全部成功，期间指令下发 P99 增幅不超过 10% |
| G7 | 按固件版本检索设备 | `firmware_version` 可用于设备检索与一次性任务目标，[device 设计](device.md) §5.5.7 的版本序用例在 SQL 上成立 |

## 3. 非目标

- 不建升级任务表与逐设备执行表，不提供第二个创建批量升级的入口。
- 不允许一个任务覆盖另一个任务已占用的设备。用户先取消前一个任务，再创建新任务。
- 不在差分包与整包之间自动切换，不支持一个差分包对应多个源版本。
- 平台不解包升级包，不做病毒扫描。固件是设备私有格式，通用扫描没有判断依据，平台只核对大小与摘要。
- 不提供在线修改已核对升级包的签名密钥或内容。需要换密钥时重新创建升级包。
- LwM2M 对象 5 由 P6 的 connector-coap 转换为相同的 Topic（协议 §13.3），edge-agent 自升级在 P8 按普通设备处理，本服务不需要为它们预留接口。

## 4. 架构

### 4.1 组件与依赖

下图列出运行时的调用方向。设备报文经 connector、processor 到达本服务，本服务不直接调用设备侧组件，应答经 `pkg/downlink` 发布。

```mermaid
flowchart LR
  subgraph callers["调用方"]
    GW["apigw"]
    JOB["command Jobs"]
    DAT["data 用量读取"]
  end
  subgraph ota["services/ota"]
    direction TB
    SRV["service<br/>gRPC 与消费者"]
    BIZ["biz<br/>升级包、模块行、判定、令牌"]
    DATA["data<br/>仓储、对象存储、下游客户端"]
    LOOP["选主循环<br/>回报、释放、对象清理"]
    SRV --> BIZ
    LOOP --> BIZ
    DATA --> BIZ
  end
  subgraph deps["依赖"]
    PG[("PostgreSQL iot_ota")]
    S3[("SeaweedFS iot-firmware")]
    EVT[["EVENTS"]]
    DOM[["DOMAIN 与 TASKS"]]
    DOWN[["iot.down.{node}"]]
  end
  GW -->|"gRPC"| SRV
  JOB -->|"PrepareUpgrades"| SRV
  DAT -->|"BatchGetTenantUsage"| SRV
  EVT -->|"req.ota、req.firmware"| SRV
  DOM -->|"job.changed、verify、清理"| SRV
  DATA --> PG
  DATA --> S3
  DATA -->|"ReportJobExecutions"| JOB
  DATA -.->|"outbox 发布 OtaModuleRecord"| EVT
  SRV -.->|"SYSTEM_REPLY"| DOWN
```

| 组件 | 职责 | 说明 |
|---|---|---|
| service | proto 转换、鉴权上下文、消费者 | 版本与进度走批量消费者，分片走独立消费者与独立 NATS 连接 |
| biz | 升级包状态机、模块行状态机、准备升级的判定、签名、下载令牌 | 不依赖 proto、GORM、NATS、gRPC，见 [分层规范](../standards/layering.md) |
| data | 仓储、`pkg/oss`、`pkg/lro` 步骤、iam / product / device / command 客户端 | 迁移在 `internal/data/migrations` |
| 选主循环 | `report.ota` 回报判定结果，`maintenance.ota` 释放占用与清理对象 | 另有 `outbox.ota`、`task-cleanup.ota` 与 `pkg/purge` 自带的循环 |

本服务没有需要加密落库的字段，也没有跨副本共享的瞬时状态，因此不使用 KMS 与 Valkey。

### 4.2 关键决定

| 编号 | 决定 | 理由 |
|---|---|---|
| D1 | 执行状态只在 command，判定只在 ota，判定结果经 `ReportJobExecutions` 回报 | 一份执行状态不需要两边核对。版本、模块、差分是固件领域的规则，不进入通用引擎（[ADR-0062](../adr/0062-ota-ownership-and-signing.md)） |
| D2 | 每台设备每个模块一行，当前版本、正在进行的升级与待回报标记都在这一行 | 去重、成功判定、冲突裁决与查询在同一把行锁内完成，没有跨表一致性问题 |
| D3 | 上传地址绑定声明的 SHA-256，核对之后不复制对象 | 实测 SeaweedFS 4.52 拒绝内容不符的重复上传且原对象不变（第 12.3 节），复制 1 GiB 对象没有必要 |
| D4 | 平台签名绑定产品、模块、目标版本、差分源版本、大小与 SHA-256 | 只签摘要时，旧包可以冒充新版本，差分包可以冒充整包 |
| D5 | 同一升级包在同一小时内给所有设备相同的下载地址 | CDN 以完整 URL 为缓存键即可命中，不依赖厂商专有鉴权 |
| D6 | `fileId` 是绑定租户、设备与升级包的 HMAC 令牌 | 每个分片只做一次本地校验，不查库 |

## 5. 领域规则

### 5.1 模块与版本

- 模块名匹配 `^[A-Za-z0-9._-]{1,64}$`，设备省略时为 `default`。每台设备最多 20 个模块，超出后忽略新模块的上报并计数。
- 升级包的 `version` 为 1～64 字节，且必须是 `protocol/dsl` 的合法版本串。设备上报的版本为 1～64 字节可打印 ASCII（0x21～0x7E），可以不是合法版本串，平台照存原文。
- **相等一律逐字节比较**。`dsl.CompareVersion` 认为 `1.2` 与 `1.2.0`、`1.2.0+b1` 与 `1.2.0+b2` 相等，它们可能是不同的固件，因此版本序只用于判断升降级与检索。

### 5.2 升级包的创建与上传核对

```mermaid
sequenceDiagram
  autonumber
  participant U as 用户
  participant O as ota
  participant P as PostgreSQL
  participant S as SeaweedFS
  participant T as verify 任务
  U->>O: CreateOtaPackage（产品、模块、版本、大小、SHA-256）
  O->>P: 写 uploading 行，按声明大小预留存储配额
  U->>O: :generateUploadUrl
  O-->>U: 预签名 PUT 与必须携带的请求头
  U->>S: PUT 内容（头中含 x-amz-checksum-sha256）
  S-->>U: 内容与摘要不符时 400 且不保存
  U->>O: :complete
  O->>S: HEAD，核对大小与 SHA-256
  O->>P: 置 checking，同事务创建 verify 任务
  loop 每步 128 MiB
    T->>S: 4 次 32 MiB 范围读取
    T->>P: 保存 SHA-256 与 MD5 的中间状态
  end
  T->>P: 摘要一致则写签名并置 unverified
```

1. **创建**：经 `pkg/productclient` 读取产品配置，取得 `product_key`。产品不存在返回 `OTA_PRODUCT_NOT_FOUND`。同一（产品、模块、版本、源版本）已有未删除且未核对失败的升级包时返回 `OTA_PACKAGE_DUPLICATED`。`sign_method` 为 `SHA256` 时确定签名密钥，未指定则取当前密钥。事务内先插入升级包，最后条件更新用量行。
2. **签发上传地址**：对象键固定为 `{tenantId}/ota/packages/{packageId}`。`Content-Length`、`Content-Type: application/octet-stream` 与 `x-amz-checksum-sha256` 都签入地址，有效期取 2 小时与剩余上传期限的较小值。上传期限为创建后 24 小时，期限内可以重复签发。
3. **完成**：在事务外 `HEAD` 对象。不存在、大小不符、摘要不符返回 `OTA_PACKAGE_UPLOAD_INVALID`，metadata `rule` 分别为 `not_found`、`size_mismatch`、`digest_mismatch`，状态不变，用户可以重传。存储没有返回摘要时按 `INTERNAL` 失败，不当作通过。状态已不是 `uploading` 时直接返回当前资源，因此重复调用没有副作用。
4. **内容核对**：任务种类为 `verify`，指核对文件内容，与第 6.8 节的测试设备验证是两件事。每步读取 128 MiB，SHA-256 与 MD5 的中间状态（108 与 92 字节）写入检查点，重投时从已提交的偏移继续。最后一步核对总长度与 SHA-256，写入 MD5，对 `SHA256` 包签名，状态置为 `unverified`。任务失败时经 `OnTerminal` 在同一事务内置 `check_failed`、释放配额并安排删除对象。
5. **对象清理**：`maintenance.ota` 按 `object_sweep_at` 删除对象。用户删除升级包或核对失败时该列置为当前时间，立即删除一次。上传地址在此之后仍可能有效，相同内容可以被再次写入（实测），因此删除后若未到创建后 26 小时，把该列改为那一时刻再删除一次，之后置空。26 小时等于 24 小时上传期限加 2 小时在途上传余量。一直未完成上传的升级包在创建后 26 小时先在行锁内软删除，再删除对象，此后到达的 `:complete` 返回 `OTA_PACKAGE_NOT_FOUND`。

存储在接收时已校验摘要，仍要重新读取内容有两个原因：`MD5` 包需要平台计算出的摘要，且结论不依赖存储实现的某个版本。

### 5.3 平台签名

**输入格式**。签名输入是 7 行 UTF-8 文本，行与行之间用一个 `0x0A` 分隔，末尾没有换行：

```text
starling-ota-v1
{productKey}
{module}
{version}
{baseVersion}
{size}
{sha256}
```

| 行 | 取值 |
|---|---|
| `productKey` | 目标设备所属产品，子设备用自己的产品 |
| `module`、`version` | 与升级通知中的字段相同，`module` 始终写出，包括 `default` |
| `baseVersion` | 差分包的源版本。整包为空行，因此差分包与整包的签名不能互换 |
| `size` | 升级包字节数，十进制，无前导零 |
| `sha256` | 64 位小写十六进制 |

签名算法为 Ed25519（RFC 8032 的 PureEdDSA，不做预哈希，没有 context），结果为 64 字节，通知中以标准 Base64（带填充）表示。各字段的字符集都不含换行，拼接没有歧义。`signMethod` 为 `MD5` 时不下发 `platformSign` 与 `platformSignKeyId`，此时只有传输完整性校验，设备侧文档与控制台都要写明。

**测试向量**。私钥种子为 RFC 8032 §7.1 TEST 1 的公开向量，只用于测试。向量由 Go `crypto/ed25519` 计算，并用 OpenSSL 验证通过。

| 项 | 值 |
|---|---|
| 公钥（十六进制） | `d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a` |
| 升级包内容 | ASCII `starling firmware test vector` 加一个 `0x0A`，共 30 字节 |
| SHA-256 | `adaa5f412a639e2a11941b367dc86812ca82b5e60d5a0ac3cfa7561fd6d35d34` |
| MD5 | `147eec4c9dbd707e5661d252b5020905` |
| 公共字段 | `productKey=a1B2c3D4e5F`，`module=default`，`version=1.3.0`，`size=30` |
| 整包签名输入 | 110 字节，第 5 行为空 |
| 整包签名 | `Vzn5JseMdoEnlBwo469TUS1+v6rJR30tZt8KhKekKfFRX8GfzAUwZ2odkdr7SIxNGZwuRlrAftv7ekp5p6qGDQ==` |
| 差分包签名输入 | `baseVersion=1.2.0`，115 字节 |
| 差分包签名 | `WVzr24gXfZoB++7ls7Q5mjwj2imYIhGtyNrmGEURvgx+Mcblm+rh1ZRp7pJWobHJZMODSduQpRaBeTMfSurNAw==` |

整包签名输入的十六进制为 `737461726c696e672d6f74612d76310a61314232633344346535460a64656661756c740a312e332e300a0a33300a` 后接 SHA-256 文本的 ASCII 编码。用整包签名验证差分包输入必须失败。

**密钥保管**。每个部署环境一套密钥，不分租户。`productKey` 全局唯一，签名已经绑定产品，按租户分密钥只会增加设备内置公钥的数量。

| 配置 | 含义 | 在 `ListOtaSigningKeys` 中的状态 |
|---|---|---|
| `signing.active` 指向的 kid | 创建升级包时的默认密钥 | `ACTIVE` |
| `signing.keys.<kid>.private_key` | 可用于签名，创建时可以指定 | `AVAILABLE` |
| 只有 `signing.keys.<kid>.public_key` | 只公布公钥，供新固件提前内置，或供已签名的旧包继续下发 | `PUBLISHED` |

kid 匹配 `^[a-z0-9]{1,32}$`。密钥对由 `iotctl jwt keypair --dir <受控目录> --kid ota202601` 生成，输出 PKCS#8 私钥 `<受控目录>/ota202601.key` 与 PKIX 公钥 `<受控目录>/ota202601.pub`。私钥经 `IOT_OTA_SIGNING__KEYS__OTA202601__PRIVATE_KEY_FILE` 挂载，只有 ota 持有。启动时核对公私钥配对，生产模式命中开发密钥拒绝清单时拒绝启动。不复用 iam 的 JWT 密钥，两者用途与轮换周期不同。

**轮换**：先生成下一把密钥并只公布公钥；随固件把新公钥带到设备，该固件仍用旧密钥签名；设备覆盖完成后把 `signing.active` 切到新密钥；只信任旧公钥的设备全部迁移后移除旧私钥，保留公钥，使已签名的旧包仍可下发。设备固件应至少内置当前与下一把两个公钥。

**泄露**：从配置中移除该 kid 的公钥与私钥。升级包的 `sign_key_id` 不在配置中时，`PrepareUpgrades` 与 `firmware/get` 都不再下发它，用户用其他密钥重新创建升级包。只内置了泄露公钥的设备无法远程修复，这一限制写入 SDK 与接入文档。

### 5.4 差分包

差分包只有一个 `base_version`，与设备当前版本逐字节相等才下发，不相等返回 `SKIPPED`。通知中增加 `baseVersion` 字段，设备在写入前再次核对，它也在签名范围内。升级过程中设备以既非源版本也非目标版本重新上报时，差分包立即判为失败，因为写入的基础已经改变。

### 5.5 模块行与次序

版本上报每次上线都会发生，绝大多数没有变化。EVENTS 会重投，同一消费者的多个副本会并行处理，设备也会在不同节点间重连。模块行用次序键 `(epoch, receive_time, mid)` 判断先后，按元组比较，只接受更大的键。

- `epoch` 由 connector 在每次登记会话时生成，单调递增，能区分跨节点重连的先后。`receive_time` 只在同一会话内比较，不受节点时钟差影响，`mid` 用来区分同一毫秒的报文。
- 版本上报与进度上报各有一组次序键：`version_*` 与 `step_*`。
- `revision` 在版本变化或一次占用结束时加 1，作为 `OtaModuleRecord` 的版本号。

**占用**指一次执行对该行的独占，由 `PrepareUpgrades` 建立，字段为 `job_id`、`execution_id`、`attempt`、`package_id`、源版本、目标版本与 `deadline_at`。

### 5.6 版本上报的处理

`/ota/device/inform` 的参数不合法、`simulated=true` 或租户不匹配时确认并计数，不改状态。其余在行锁内按下表顺序处理：

| 次序 | 条件 | 处理 |
|---|---|---|
| 1 | 次序键不大于 `version_*` | 忽略，计 `stale` 或 `duplicate` |
| 2 | 版本与已存不同 | 写入新版本，`revision` 加 1 |
| 3 | 有未判定的占用，且版本等于目标 | 判为成功 |
| 4 | 有未判定的占用，进度到过 100，且本次 `epoch` 大于 `step_epoch`，版本不是目标 | 判为失败，`VERSION_NOT_APPLIED` |
| 5 | 有未判定的占用，差分包，版本既非源也非目标 | 判为失败，`SOURCE_VERSION_CHANGED` |
| 6 | 其余 | 占用不变。下载或安装被断线打断时设备会再次上报源版本，由 command 在上线后重发通知，超时照常计算 |

第 2～5 行任一发生时，同一事务经 outbox 写一条 `OtaModuleRecord`。版本变化与占用结束同时发生时只写一条，`revision` 只加 1。没有占用且新版本低于旧版本时计 `iot_ota_version_regressions_total`，已结束的执行不改变。

第 4 行让坏固件尽早计入失败率：设备烧写后启动失败并回滚，会以旧版本重新上线，不必等到超时。为避免误判，协议要求设备只在即将重启切换时上报 `step=100`。

### 5.7 进度上报的处理

| 次序 | 条件 | 处理 |
|---|---|---|
| 1 | 没有模块行、没有未判定的占用，或 `jobId` 存在但与占用不同 | 忽略并计数 |
| 2 | `receive_time` 早于 `prepared_at`，或次序键不大于 `step_*` | 忽略。前一次尝试延迟到达的失败不影响本次。两个时间来自不同节点，依赖各节点时钟同步，要求与其他服务相同 |
| 3 | `step` 为 1～100 | 写入 `step_*`，首次时记录 `started_at` 并把阶段改为 `upgrading`，安排回报 `IN_PROGRESS`。`step=100` 且 `version_epoch` 已大于本次 `epoch` 时，说明重新上线后的版本上报先被处理，直接按第 5.6 节第 4 行判定 |
| 4 | `step` 为 -1～-4 | 判为失败，原因依次为 `DEVICE_REPORTED_FAILURE`、`DOWNLOAD_FAILED`、`VERIFY_FAILED`、`BURN_FAILED` |
| 5 | 其他取值 | 忽略，计 `invalid` |

`desc` 只作为说明，截断到 256 字节，不参与判定。`step=100` 不代表成功。一次执行以先成立的判定为准，之后到达的上报只更新版本。

## 6. 关键流程

### 6.1 从放行到结果

```mermaid
sequenceDiagram
  autonumber
  participant J as command
  participant O as ota
  participant D as 设备
  participant S as 对象存储或 CDN
  participant V as device
  J->>O: PrepareUpgrades（100 台以内）
  O->>O: 行锁内判定并登记占用
  O-->>J: READY 与通知报文
  J->>D: NOTIFY /ota/device/upgrade
  D->>S: 下载，或经 MQTT 分片下载
  D->>O: progress（经 connector、processor）
  O->>J: ReportJobExecutions（IN_PROGRESS）
  D->>D: 核对摘要与平台签名，烧写，重启
  D->>O: inform（新版本）
  O->>O: 版本等于目标，记成功，同事务写 outbox
  O->>J: ReportJobExecutions（SUCCEEDED）
  O-->>V: OtaModuleRecord，更新 firmware_version
```

### 6.2 准备升级

`PrepareUpgrades` 在一个租户事务内完成，`lock_timeout` 为 1 秒。加锁次序固定为 `ota_package`、`ota_job`、`ota_device_module`（按 `device_id, module`），本服务其他事务沿用同一次序，不会互相等待成环。

**整次调用的检查**，不满足时整批失败，不改变任何行：

| 条件 | 返回 |
|---|---|
| 升级包不存在或已删除 | `OTA_PACKAGE_NOT_FOUND` |
| 用途为 `DEPLOY` 而升级包不是 `verified`，用途为 `VERIFY` 而不是 `unverified` 或 `verified` | `OTA_PACKAGE_STATE_INVALID` |
| `SHA256` 包的 `sign_key_id` 不在当前配置中 | `OTA_SIGNING_KEY_UNAVAILABLE` |
| 下载方式为 MQTT 而升级包超过 16 MiB | `OTA_DOWNLOAD_PROTOCOL_UNSUPPORTED` |
| 该任务已经结束 | `OTA_JOB_ENDED` |

以上均为 `FAILED_PRECONDITION` 或 `NOT_FOUND`，重试不会改变结果，command 收到后暂停任务并写明原因，执行保持 `QUEUED`。`UNAVAILABLE` 与超时按原 `(execution_id, attempt)` 重试。

首次调用时以任务 ID 写入 `ota_job`（`INSERT … ON CONFLICT DO NOTHING`，已由事件建行时用条件更新补上空缺的参数），保存用途、下载方式、地址有效期与 `extData`，供 `firmware/get` 重新生成同样的通知。写入之后才以 `FOR SHARE` 锁定该行，两个事务因此不会各持共享锁再互相等待更新锁。后续调用的参数与已存不同时返回 `INVALID_ARGUMENT`，任务参数在 command 侧不可变，出现即为程序错误，command 按操作失效暂停任务。

**迟到请求**。锁定模块行后，若请求中任一项的占用截止已过，整批回滚并返回 `DEADLINE_EXCEEDED`（`TIMEOUT`）。若同一执行已有更晚尝试的占用，旧请求整批回滚并返回 `ABORTED`（`CONFLICT`），不覆盖新占用或返回新尝试的地址。这两种情况没有对应的逐项原因（[`UpgradeResult`](../../api/proto/iot/ota/v1/internal_service.proto)）。command 对仍在放行的行按[Jobs 第 5.4 节](p4-jobs.md)的准备结果未知处理。恢复时仅重做尚未截止的当前尝试。

**逐台判定**，对加锁后的模块行按下列顺序取第一个成立的结论：

| 次序 | 条件 | 结论与原因 |
|---|---|---|
| 1 | 没有模块行 | `DEFERRED`，`VERSION_NOT_REPORTED` |
| 2 | 模块行的产品与升级包不同 | `SKIPPED`，`PRODUCT_MISMATCH` |
| 3 | 同一执行、同一尝试的占用未判定 | `READY`。重新签发地址，不改变截止时间或进度 |
| 4 | 占用已判定、结果尚未回报，且不是同一执行更早的尝试 | `DEFERRED`，`RESULT_PENDING` |
| 5 | 占用未判定且未过截止时间，属于其他执行 | `SKIPPED`，`MODULE_OCCUPIED`，附冲突任务 ID |
| 6 | 当前版本等于目标 | `ALREADY_APPLIED` |
| 7 | 占用未判定且未过截止时间，属于同一执行更早的尝试 | `DEFERRED`，`PREVIOUS_ATTEMPT_ACTIVE` |
| 8 | `source_versions` 非空且不含当前版本，或差分包源版本不符 | `SKIPPED`，`SOURCE_VERSION_MISMATCH` |
| 9 | 未允许降级，且当前版本高于目标 | `SKIPPED`，`DOWNGRADE_NOT_ALLOWED` |
| 10 | 未允许降级，且当前版本不是合法版本串 | `SKIPPED`，`VERSION_NOT_COMPARABLE` |
| 11 | 其余 | 登记占用，`READY` |

- 第 3 行处理同一尝试的重复调用。command 放行租约到期后重做、设备重新上线后重新通知，均使用相同的 `(execution_id, attempt)`、`message_id` 和 `deadline_time`。模块截止固定为该次执行截止加 30 秒，重做只换地址，不延长模块占用。
- 第 4 行保证已判定的结果不会被新任务覆盖。回报通常在 1 秒内完成，60 秒后重试即可通过。重做放行或重新通知遇到这一行时，command 不发送通知，结果随后由回报结算。
- 第 5 行先于全部与当前版本有关的结论，包括 `ALREADY_APPLIED`，因为正在进行的升级会改变当前版本。例如任务 A 正把设备从 v1 升到 v2，此时创建的回滚任务以 v1 为目标，若先比较版本，会把仍在下载 v2 的设备记为成功。command 对这一结论的处理见 [Jobs](p4-jobs.md) 第 5.4 节。
- 第 7 行可能出现在时钟偏差、提前失败或旧请求迟到时。正常超时后最短重试间隔 60 秒，大于占用截止与执行截止之差 30 秒。若旧请求仍有效且先取得空闲模块，后续尝试按第 7 行等待。Jobs 对同一设备跨尝试只计算一次阶段名额。
- 第 11 行遇到已过期而未清除的旧占用时，先以 `EXPIRED` 结束它并写 `OtaModuleRecord`，再登记新占用。
- 占用时清空 `step`、`started_at` 与 `report_due_at`，保留 `step_*` 次序键。

`READY` 的结果包含完整的通知报文：`id` 为请求中的 `message_id`，`method` 为 `ota.device.upgrade`，`params` 见协议 §8.2。command 用设备的产品标识与设备名生成 Topic。报文含短期下载地址，command 不落库、不写日志，每次发送前重新调用本方法。

### 6.3 升级查询

`firmware/get` 与版本、进度上报共用消费者 `ota-report`，在同一批事务内处理，提交后应答。升级包与任务行只读取不加锁，不影响第 6.2 节的加锁次序：

- 占用未判定、未过截止时间、任务未结束、升级包与签名密钥可用时，应答 200，`data` 与通知的 `params` 相同，下载地址重新签发。首次查询时记录 `started_at`、把阶段改为 `upgrading`，并安排回报 `IN_PROGRESS`。按 [ADR-0071 提议](../adr/0071-ota-stage-admission.md)，模块占用提交前 command 已预扣阶段与在途名额。查询可早于 `READY` 应答或通知。回报推进放行中的执行时沿用原截止，通知未写出也不能退还该设备的阶段名额（[Jobs](p4-jobs.md) 第 5.4～5.6 节）。
- 其他情况应答 200 与空对象。未放行的设备查不到升级。阶段、速率与时间窗口限制放行。暂停、取消提交至 ota 观察到结束的间隔内，已占用的设备仍可能取得升级。
- `module` 不合法应答 460。处理时刻晚于 `receive_time` 30 秒时不应答。`want_ack=false` 时只更新状态。

应答用 `pkg/downlink` 发布，类别 `SYSTEM_REPLY`、来源 `ota`、QoS0、10 秒过期，`node`、`connection_id` 取自请求，子设备填写 `gateway_id`。发布失败只计数，设备会以同一 `id` 重发。

#### TLA+ 模型

[UpgradeStage](tla/ota/UpgradeStage.tla) 的[名额保留场景](tla/ota/UpgradeStage.charged.cfg)以两台设备、一个名额、一次接管与一次重试检查主动查询和通知的收件人并集、模块占用和阶段计数。TLC 探索 1704 个不同状态。模型保守地保留旧查询机会，不检查签名地址、过期精度、版本比较与实际烧写。见[验证附录](tla/ota/README.md#灰度阶段内可取得升级的设备数)。准备和回报逻辑尚待 OT-7、OT-8 实施。

### 6.4 结果回报

判定与 `report_due_at` 在同一事务写入。`report.ota` 的持有者每 500 毫秒用平台账号取出到期的 `(tenant_id, id)`，每轮不超过 1000 行，按租户分组，每 100 行调用一次 `ReportJobExecutions`，并发 8。

| 逐项结果 | 处理 |
|---|---|
| `APPLIED`，回报的是进度 | `report_version` 未变时清除 `report_due_at`。期间又有新进度则保留，下一轮再发 |
| `APPLIED`，回报的是终态 | 清除占用，阶段回到 `idle` |
| `CONFLICT`、`NOT_FOUND` | command 已经结束该次尝试。清除占用，未判定的以 `RELEASED` 写 `OtaModuleRecord` |
| 整次调用失败 | 保留标记，循环按 1、2、4 秒退避，上限 30 秒 |

- 处理结果时以 `(execution_id, attempt, report_version)` 等于发送时的值为条件更新。发送期间该行已被其他执行或新的尝试接管时更新 0 行，迟到的结果不会清除新的占用。
- 首次开始与终态立即回报。之后的进度延迟 5 秒再发，期间的多次进度合并为最后一次，减少 command 的写入。
- 回报成功后进程崩溃会重发一次。command 对相同结果返回 `APPLIED`，该次尝试已以其他结果结束或已开始新的尝试时返回 `CONFLICT`，两种应答都清除占用。`CONFLICT` 只在该次尝试已经结束时出现，因此不会误清正在进行的升级。
- `progress` 取 `step` 的正值，成功时为 100，只由升级查询触发或判为失败时为 0。`status_details` 为 `{"step", "desc", "sourceVersion", "targetVersion"}`，不超过 4 KiB。

### 6.5 任务结束与释放

`ota-dom-command` 消费 `dom.command.job.changed`，忽略 `type` 不是 `ota_upgrade` 的事件，按 `job_revision` 条件更新 `ota_job`。收到创建事件即建行，因此升级包的引用在首次放行之前就可见。

创建任务与删除升级包可能同时发生，此时事件到达时升级包已删除，`ota_job` 照常建行，由 `PrepareUpgrades` 返回 `OTA_PACKAGE_NOT_FOUND` 使任务暂停。

任务状态为 `COMPLETED`、`CANCELED` 或 `FAILED` 时：

1. 同一事务内把 `ota_job` 置为 `ended` 并设置 `release_pending`，用途为 `VERIFY` 时同时判定验证结果（第 6.8 节）。`firmware/get` 随即不再返回该任务的升级。
2. `maintenance.ota` 每秒检查一次 `release_pending`，任务结束后 10 秒内开始释放，每批 500 行。释放之前，对同一设备的新升级得到 `SKIPPED` 与冲突任务 ID，command 查到该任务已经结束或正在强制取消，或该设备在其中的执行已经结束，按推迟处理，60 秒后重新放行。处理方式：已判定的直接清除，未判定的以 `RELEASED` 写 `OtaModuleRecord`。一批取不到行时清除 `release_pending`。

设备此时可能仍在烧写，之后上报的版本照常更新，不影响已结束的任务。因此回滚到旧版本时，应先暂停或普通取消原任务，等在途执行结束后再创建回滚任务。强制取消会提前释放占用，仍在下载的设备当前版本还是旧版本，回滚任务会得到 `ALREADY_APPLIED`，设备之后却可能切换到被取消的版本。`PrepareUpgrades` 对 `ota_job` 加共享锁，结束事件加排他锁，因此释放开始之后不会再出现该任务的新占用。

### 6.6 HTTPS 与 CDN

- 地址有效期由任务参数 `url_ttl` 指定，默认 24 小时，范围 1～167 小时。签名时间向下取整到整点，签名有效期固定为 `url_ttl` 加 1 小时，因此同一升级包、同一整点小时、同一 `url_ttl` 的地址逐字节相同，剩余有效期不少于 `url_ttl`。SigV4 上限为 168 小时，所以 `url_ttl` 上限是 167 小时。
- 上传与控制台下载使用 `oss.public_endpoint`。给设备的地址使用 `cdn.endpoint`，为空时同 `oss.public_endpoint`。两者用不同的 `oss.Client` 实例，CDN 不需要支持上传。生产环境两个地址都必须是 `https`。
- CDN 只作缓存，源站仍是自托管的 SeaweedFS。CDN 以完整 URL 为缓存键，回源保留原 `Host` 或带 `X-Forwarded-Host`，否则签名校验失败（实测 403）。不得配置为忽略查询串，否则未签名的请求也能读到缓存中的固件。
- 对象写入后不变，设备可以用 `Range` 断点续传。地址过期后设备用 `firmware/get` 换新，`sign` 未变时从已下载的偏移继续。
- 代价是同一租户的设备共用一个短期地址。取得该地址的人可以在有效期内下载固件，与每台设备单独地址相比没有扩大可下载的内容。

### 6.7 MQTT 分片下载

**令牌**。`fileId` 为 `fw-` 加 41 字节的 base64url（无填充），共 58 个字符：

| 偏移 | 长度 | 内容 |
|---|---|---|
| 0 | 1 | 格式版本 `0x01` |
| 1 | 16 | 升级包 ID |
| 17 | 4 | 文件长度，大端无符号整数 |
| 21 | 4 | 过期时间，Unix 秒，大端无符号整数，与 `url_ttl` 对应 |
| 25 | 16 | HMAC-SHA256 的前 16 字节 |

HMAC 的输入依次为 ASCII `starling-ota-file-v1`、一个 `0x00`、16 字节租户 ID、16 字节设备 ID、令牌的前 25 字节。租户与设备 ID 不写入令牌，校验时取自事件的可信身份，因此令牌换一台设备使用即失败。密钥为 `file_token.key`，至少 32 字节，轮换期内同时接受 `file_token.previous_key`。能否下载只由令牌判断：请求来自令牌绑定的设备且令牌未过期即可，不查询模块行的占用与任务状态。

测试向量：密钥为 `0x00`～`0x1f`，租户、设备、升级包 ID 依次为 `0190f3f0-0000-7000-8000-000000000001`、`…002`、`…003`，长度 1048576，过期时间 1798416000，结果为 `fw-AQGQ8_AAAHAAgAAAAAAAAAMAEAAAazGmgELp2GsbkynuCmLFAqD-EEY`。

**处理**。消费者 `ota-firmware` 只读，按下列顺序处理每个请求，应答一律使用协议 §8.5 的二进制帧，编解码用[设备数据与文件](p4-device-ops.md)定义的 `protocol/chunk`：

1. 处理时刻晚于 `receive_time` 10 秒：确认并计数，不读取、不应答。设备按协议 §4.8 已经重发，再应答旧请求只会重复占用带宽。
2. `chunk.ParseRequest` 校验请求。字段缺失或类型不符（`ErrInvalidRequest`）应答 460，`size` 不在 256～131072 或 `offset` 为负（`ErrOutOfRange`）应答 6401。`size` 省略时取 65536。
3. 令牌格式错误、HMAC 不符或已过期：应答 6400。文件长度取自令牌，`offset` 不小于文件长度时应答 6401。
4. 依次向连接、租户、副本三个令牌桶预约字节数，每个请求至少按 64 KiB 计。需要等待超过 2 秒时撤销预约并应答 429，否则等到预约时刻再继续。
5. 按 128 KiB 整块读取进程内缓存，未命中时从对象存储范围读取，同一块的并发请求合并为一次。对象不存在应答 6400，存储超时或出错应答 503。
6. 组帧并发布应答，然后确认消息。

块缓存的键为（升级包 ID，块号），内容不可变，不需要失效。同一批升级读取同一个包，每个副本对一个 1 MiB 的包只回源 8 次。

| 令牌桶 | 每副本速率 | 突发 | 作用 |
|---|---:|---:|---|
| 副本 | 8 MiB/s | 8 MiB | 限制占用的 core NATS 与 connector 带宽 |
| 租户 | 4 MiB/s | 4 MiB | 一个租户最多占一半 |
| 连接 | 2 MiB/s | 1 MiB | 2 个副本同时突发合计 32 片，占 connector 单连接写队列（64 条）的一半。网关下多台子设备同时下载时，队列仍有余量写出指令等其他下行 |

取消任务、停用租户都不能收回已发出的令牌与预签名地址。设备仍能连接时，令牌在过期前可以继续使用，预签名地址在过期前始终可以下载。下载本身不改变设备状态，之后的进度与版本上报不再影响已结束的任务。

### 6.8 测试设备验证

验证使用真实的升级链路：用户创建用途为 `VERIFY` 的 `ota_upgrade` 任务，目标为不超过 20 台的设备列表。任务结束事件满足以下全部条件时，升级包由 `unverified` 置为 `verified`：

- 任务状态为 `COMPLETED`；
- 失败、超时、拒绝的设备数都为 0；
- 至少 1 台设备成功，且不计因 `ALREADY_APPLIED` 而成功的设备。设备原本就是目标版本不能证明升级包可用。

不满足时保持 `unverified`，可以再次创建验证任务。`verified` 之后不会退回。

### 6.9 子设备

子设备用自己的 Topic 上报与接收通知，事件的 `device_id` 为子设备，`gateway_id` 为网关。模块行、签名中的 `productKey` 与下载令牌都按子设备计算，网关只转交。网关离线时子设备会话随之下线，未放行的执行留在 command 的排队状态，已经开始的执行照常计时。

### 6.10 设备固件版本

device 保存默认模块版本的只读副本，用于检索与目标解析。device 新增三列，写入方只有 durable `device-ota`：

| 列 | 类型 | 说明 |
|---|---|---|
| `firmware_version` | `text NOT NULL DEFAULT ''` | 设备上报的原文，空串表示未上报 |
| `fw_version_key` | `bytea` | `dsl.VersionKey` 的结果，不是合法版本串时为 NULL |
| `fw_version_revision` | `bigint NOT NULL DEFAULT 0` | 已应用的 `OtaModuleRecord.revision` |

迁移先用三条带常量默认值的 `ADD COLUMN`，再以独立文件并发建索引 `idx_device_tenant_id_fw_version_key (tenant_id, fw_version_key) WHERE deleted_at IS NULL`。设备表现有 6 个索引，P4 增加本索引、网关归属索引 1 个与清理索引 2 个，合计 10 个，超过 PG-35 的建议值，在改动记录中说明。

`device-ota` 批量消费 `iot.evt.*.ota.>`：每批 50 条或 50 ms，每分区并发 1，AckWait 30 秒，处理时限 10 秒，MaxDeliver 20，MaxAckPending 500，使用[设备数据与文件](p4-device-ops.md)定义的 `request_db` 连接池，按 `fw_version_revision` 条件更新去重。它核对 ce-source 为 `/iot/ota`，只取 `module=default`，同一批内每台设备保留 `revision` 最大的一条，先按 ID 顺序加锁再更新：

```sql
UPDATE device d SET firmware_version = v.version, fw_version_key = v.version_key, fw_version_revision = v.revision
FROM unnest(?::uuid[], ?::text[], ?::bytea[], ?::bigint[]) AS v(device_id, version, version_key, revision)
WHERE d.tenant_id = ? AND d.id = v.device_id AND d.deleted_at IS NULL
  AND d.fw_version_revision < v.revision
```

占用结束而版本未变的记录也要写入 `fw_version_revision`，否则之后重投的较早记录会把版本改回旧值。这类记录每次升级至多一条，且不涉及索引列。更新不改设备的 `revision` 与 `updated_at`，不写设备范围日志，不发布领域事件，口径与激活时间相同，批量升级不会让认证缓存失效，也不争用租户级的范围时钟。设备已删除时没有命中行，直接确认。

DSL 字段 `firmware_version` 去掉 `Unavailable`，`services/device/internal/data/dslsql.go` 增加片段，绑定参数为 `dsl.VersionKey(取值)`：

| 运算符 | 片段 |
|---|---|
| `=`、`<`、`<=`、`>`、`>=` | `(d.fw_version_key IS NOT NULL AND d.fw_version_key <运算符> ?)` |
| `!=` | `d.fw_version_key IS DISTINCT FROM ?`，未上报版本的设备满足该条件 |

`bytea` 的比较运算符在 PostgreSQL 17 都是 LEAKPROOF，FORCE RLS 下可以走上述索引（第 12.3 节）。`Device` 资源增加只读字段 `firmware_version`。引用该字段的动态分组不能作为规则范围，持续型任务的目标条件也不能使用它，见共享契约 §7.2。

### 6.11 清理与用量

清理由 `pkg/purge` 驱动，消费者为 `ota-dom-purge`，协议见[清理与注销](p4-purge.md)。本服务的清单：

| 范围 | 动作 | 核实残留 |
|---|---|---|
| 设备批次 | 按 `device_id` 删除 `ota_device_module` | 行数为 0 |
| 产品 | 取消该产品未结束的 `verify` 任务，把尚未删除的升级包按第 7.1 节软删除，在同一事务内扣减用量，不再签发上传地址。创建不足 26 小时的升级包等到那一时刻再处理，因为仍有效的上传地址能把对象重新写入，期间上报 `VERIFYING`。对每个升级包先删除对象并以 `HEAD` 确认不存在，再用应用账号在一个事务内删除它的 `ota_job` 与升级包行，此时不再改动用量。最后删除残留的 `ota_device_module` | `ota_package`、`ota_job`、`ota_device_module` 中该产品的行数为 0 |
| 租户 | 取消该租户的 `verify` 任务，逐个升级包删除对象，再按前缀 `iot-firmware/{tenantId}/ota/` 删除剩余对象，然后删除 `ota_package`、`ota_job`、`ota_device_module`、`ota_task`、`ota_tenant_usage` 中该租户的全部行 | 五张表行数为 0，列举 `iot-firmware/{tenantId}/ota/` 为空 |

- 用户先前软删除的升级包同样清理。每个升级包的用量只扣减一次，发生在进入 `check_failed` 或软删除时，以先到者为准。软删除以 `deleted_at IS NULL` 为条件更新，因此清理中断后重做不会重复扣减，删除行时也不需要判断是否扣减过。
- 产品级清理的轮次大于 1 时，说明是恢复备份后的重做。此时另外列举 `iot-firmware/{tenantId}/ota/`，删除没有对应升级包行的对象，见[清理与注销](p4-purge.md)第 5.5 节。
- `verify` 任务只会因清理而取消。`OnTerminal` 收到取消时不改变升级包与用量，由后续的软删除扣减。
- `ota-dom-command` 遇到本库已有租户级 `purge_job` 的租户时只确认，不写 `ota_job`。command 清理时强制取消任务并发布 `dom.command.job.changed`，照常建行会让第二轮清理仍删到数据。
- `mq_outbox` 不删除，已发布的记录 7 天后到期，与其他服务相同。

`BatchGetTenantUsage` 用平台账号一次读取 `ota_tenant_usage`，以 `firmware_storage_bytes_per_tenant` 为键返回当前字节数。没有行的租户不返回，data 按 0 处理。

## 7. 状态机

### 7.1 升级包

```mermaid
stateDiagram-v2
  state "uploading 等待上传" as Uploading
  state "checking 核对内容" as Checking
  state "unverified 待验证" as Unverified
  state "verified 已验证" as Verified
  state "check_failed 核对失败" as Failed
  state "已删除" as Deleted
  [*] --> Uploading: 创建
  Uploading --> Checking: 完成上传，大小与摘要一致
  Uploading --> Deleted: 上传期限已过
  Checking --> Unverified: 内容核对通过并签名
  Checking --> Failed: 内容不符或任务失败
  Unverified --> Verified: 验证任务通过
  Uploading --> Deleted: 用户删除
  Unverified --> Deleted: 用户删除且没有未结束的任务
  Verified --> Deleted: 用户删除且没有未结束的任务
  Failed --> Deleted: 用户删除
  Checking --> Deleted: 产品清理，verify 任务已取消
  Deleted --> [*]
```

产品清理可以从任意状态软删除升级包，图中只画出用户不能触发的一条。

| 迁移 | 触发者 | 条件 | 同事务的写入 |
|---|---|---|---|
| 创建 → `uploading` | `CreateOtaPackage` | 产品存在、标识不重复、配额足够、签名密钥可用 | 用量加声明大小，审计 |
| `uploading` → `checking` | `:complete` | `HEAD` 的大小与 SHA-256 等于声明 | 创建 `verify` 任务，清除 `object_sweep_at`，审计 |
| `uploading` → 已删除 | `maintenance.ota` | 创建后 26 小时仍未完成 | 用量扣减，系统审计 |
| `checking` → `unverified` | `verify` 任务末步 | 总长度与 SHA-256 一致 | 写 MD5 与平台签名 |
| `checking` → `check_failed` | `OnTerminal` | 摘要不符、对象缺失、签名密钥已移除、重试耗尽或 1 小时未推进 | 用量扣减，写 `check_error`，安排删除对象 |
| `unverified` → `verified` | `ota-dom-command` | 第 6.8 节全部条件 | 写 `verified_at`、`verify_job_id`，系统审计 |
| 任意 → 已删除 | `DeleteOtaPackage` | 不处于 `checking`，且没有未结束的任务引用 | 软删除，用量扣减（`check_failed` 已扣减过，不重复），安排删除对象，审计 |
| 任意（含 `checking`）→ 已删除 | 产品清理 | 编排者已核实产品删除，该升级包的 `verify` 任务已取消。不要求没有未结束的任务引用 | 软删除，用量扣减（`check_failed` 已扣减过，不重复），系统审计 |

### 7.2 模块行的升级占用

```mermaid
stateDiagram-v2
  state "idle 没有升级" as Idle
  state "prepared 已占用" as Prepared
  state "upgrading 设备已开始" as Upgrading
  state "settled 已判定待回报" as Settled
  [*] --> Idle: 首次版本上报
  Idle --> Prepared: PrepareUpgrades 得到 READY
  Prepared --> Upgrading: 首次进度，或 firmware/get 取到升级
  Prepared --> Settled: 上报目标版本，或上报失败
  Upgrading --> Settled: 成功、失败或回滚
  Settled --> Idle: command 确认回报，或任务结束
  Prepared --> Idle: 任务结束，或 command 已结束该次尝试
  Upgrading --> Idle: 任务结束，或 command 已结束该次尝试
  Prepared --> Prepared: 过期后被新的执行或尝试接管
  Upgrading --> Prepared: 过期后被新的执行或尝试接管
  Settled --> Prepared: 同一执行开始新的尝试
```

| 迁移 | 条件更新的依据 | 记录 |
|---|---|---|
| 登记占用 | 行锁内第 6.2 节判定，阶段为 `idle` 或占用已过期 | 接管过期占用时写 `EXPIRED` |
| 开始 | 次序键更大，占用未判定 | 回报 `IN_PROGRESS` |
| 判定 | 阶段为 `prepared` 或 `upgrading`，先到者生效 | `SUCCEEDED` 或 `FAILED`，回报终态 |
| 回报确认 | `execution_id`、`attempt` 与 `report_version` 都等于发送时的值 | 清除全部占用列 |
| 释放 | `job_id` 相等 | 未判定的写 `RELEASED` |

占用过期不主动改变状态。过期后设备仍上报目标版本的，照常判为成功并回报，由 command 按自己的状态决定接受或返回 `CONFLICT`。任务口径以 command 为准，`ota_log` 保留设备的实际结果。

## 8. 数据模型

### 8.1 实体关系

```mermaid
erDiagram
  ota_package ||--o{ ota_job : "逻辑关联 package_id"
  ota_job ||--o{ ota_device_module : "占用期间逻辑关联 job_id"
  ota_package ||--o{ ota_device_module : "占用期间逻辑关联 package_id"
  ota_package |o--o| ota_task : "check_task_id 逻辑关联"
  ota_tenant_usage ||--o{ ota_package : "同一 tenant_id 的用量"
  ota_package {
    uuid id PK "升级包 ID"
    uuid tenant_id "租户 RLS"
    uuid product_id "逻辑关联 product"
    text module "模块名"
    text version "目标版本"
    text base_version "差分源版本 空为整包"
    bytea sha256 "32 字节摘要"
    bytea platform_sign "64 字节签名"
    text state "升级包状态"
  }
  ota_job {
    uuid id PK "command 的 Job ID"
    uuid tenant_id "租户 RLS"
    uuid package_id "逻辑关联 ota_package.id"
    text purpose "deploy 或 verify"
    text state "active 或 ended"
  }
  ota_device_module {
    uuid id PK "记录 ID"
    uuid tenant_id "租户 RLS"
    uuid device_id "逻辑关联 device"
    text module "与 device_id 唯一"
    text version "当前版本"
    text phase "升级占用阶段"
    uuid execution_id "占用的执行"
    timestamptz report_due_at "待回报时刻"
  }
  ota_tenant_usage {
    uuid tenant_id UK "租户"
    bigint firmware_storage_bytes "已预留字节"
  }
  ota_task {
    uuid id PK "pkg/lro 任务"
    text kind "verify"
  }
```

### 8.2 `ota_package`

租户表，启用并强制 RLS。必备列 `id`、`tenant_id`、`created_at`、`updated_at`、`created_by`、`updated_by` 从略，各表相同。

| 列 | 类型 | 约束与说明 |
|---|---|---|
| `product_id` | `uuid NOT NULL` | 创建后不变 |
| `product_key` | `text NOT NULL` | `^[A-Za-z0-9]{8,32}$`，签名输入使用 |
| `module` | `text NOT NULL` | `^[A-Za-z0-9._-]{1,64}$` |
| `version` | `text NOT NULL` | 1～64 字节，且匹配 `^[A-Za-z0-9_]+([.-][A-Za-z0-9_]+)*(\+[A-Za-z0-9_]+([.-][A-Za-z0-9_]+)*)?$` |
| `base_version` | `text NOT NULL DEFAULT ''` | 空为整包，否则 1～64 字节可打印 ASCII，不等于 `version` |
| `display_name`、`description` | `text NOT NULL DEFAULT ''` | 64 与 1024 个字符以内 |
| `size_bytes` | `bigint NOT NULL` | 1～1073741824 |
| `sha256`、`md5` | `bytea NOT NULL`、`bytea` | 32 与 16 字节，`md5` 在核对通过后写入 |
| `sign_method` | `text NOT NULL` | `sha256` 或 `md5` |
| `sign_key_id`、`platform_sign` | `text NOT NULL DEFAULT ''`、`bytea` | `md5` 包两者为空。`sha256` 包在 `unverified`、`verified` 时签名必为 64 字节，其他状态为空 |
| `state` | `text NOT NULL` | 第 7.1 节五种取值 |
| `check_error` | `text NOT NULL DEFAULT ''` | `DIGEST_MISMATCH`、`SIZE_MISMATCH`、`OBJECT_MISSING`、`SIGNING_KEY_UNAVAILABLE`、`CHECK_TIMEOUT`、`STORAGE_UNAVAILABLE` |
| `check_task_id`、`verify_job_id` | `uuid` | 核对任务与通过验证的 Job |
| `verified_at` | `timestamptz` | 当且仅当 `verified` 时非空 |
| `upload_expire_at` | `timestamptz NOT NULL` | 创建后 24 小时 |
| `object_sweep_at` | `timestamptz` | 下次删除对象的时刻，创建时为创建后 26 小时，进入 `checking` 后为空 |
| `revision`、`deleted_at` | `bigint NOT NULL DEFAULT 1`、`timestamptz` | 生成 etag，软删除 |

索引：`pk_ota_package (id)`；`uk_ota_package_identity (tenant_id, product_id, module, version, base_version) WHERE deleted_at IS NULL AND state <> 'check_failed'`；`idx_ota_package_tenant_id_created_at_id (tenant_id, created_at, id) WHERE deleted_at IS NULL`；`idx_ota_package_tenant_id_product_id (tenant_id, product_id)`；`idx_ota_package_object_sweep_at (object_sweep_at) WHERE object_sweep_at IS NOT NULL`。

软删除满 180 天且 `object_sweep_at` 为空的行由 `maintenance.ota` 物理删除，与审计保留期一致。

### 8.3 `ota_job`

`id` 直接使用 command 的 Job ID。它不是执行状态的副本，只保存 ota 需要的三件事：升级包被哪些未结束的任务引用、生成通知所需的任务参数、剩余占用是否已释放。

| 列 | 类型 | 约束与说明 |
|---|---|---|
| `package_id` | `uuid NOT NULL` | 取自事件 `ref` 或 `PrepareUpgrades` |
| `purpose` | `text NOT NULL` | `deploy`、`verify` |
| `state` | `text NOT NULL DEFAULT 'active'` | `active`、`ended`，`ended` 时 `ended_at` 非空 |
| `job_revision` | `bigint NOT NULL DEFAULT 0` | 已应用事件的 `revision`，0 表示尚未收到事件 |
| `download_protocol`、`url_ttl_seconds` | `text`、`integer` | `https` 或 `mqtt`，3600～601200。首次 `PrepareUpgrades` 写入，两者同时为空或非空 |
| `ext_data` | `jsonb NOT NULL DEFAULT '{}'` | JSON 对象，不超过 4 KiB |
| `release_pending` | `boolean NOT NULL DEFAULT false` | 仅 `ended` 时可为真 |
| `ended_at` | `timestamptz` | 保留期 30 天，从此起算 |

索引：`pk_ota_job (id)`；`idx_ota_job_tenant_id_package_id (tenant_id, package_id)`；`idx_ota_job_release_pending (ended_at) WHERE release_pending`；`idx_ota_job_ended_at (ended_at) WHERE state = 'ended'`。

### 8.4 `ota_device_module`

| 列 | 类型 | 约束与说明 |
|---|---|---|
| `device_id`、`product_id` | `uuid NOT NULL` | 取自事件的可信身份 |
| `module` | `text NOT NULL` | 同升级包 |
| `version` | `text NOT NULL DEFAULT ''` | 64 字节以内。空串只在建行事务内出现 |
| `version_epoch`、`version_time`、`version_mid` | `bigint`、`timestamptz`、`uuid`，均 `NOT NULL` | 最近一次有效版本上报的次序键 |
| `revision` | `bigint NOT NULL DEFAULT 0` | `OtaModuleRecord` 的版本号 |
| `phase` | `text NOT NULL DEFAULT 'idle'` | 第 7.2 节四种取值 |
| `job_id`、`execution_id`、`attempt`、`package_id` | `uuid`、`uuid`、`integer`、`uuid` | 占用列，`idle` 时全部为空，其他阶段全部非空 |
| `source_version`、`target_version`、`is_diff` | `text`、`text`、`boolean` | 占用列 |
| `prepared_at`、`deadline_at` | `timestamptz` | 占用列，`deadline_at` 取请求的 `deadline_time` |
| `started_at` | `timestamptz` | 首次进度或首次查询 |
| `step`、`step_epoch`、`step_time`、`step_mid` | `smallint`、`bigint`、`timestamptz`、`uuid` | `step` 为 -4～100 且不为 0 |
| `outcome`、`settled_at` | `text`、`timestamptz` | `succeeded`、`failed`，当且仅当 `settled` 时非空 |
| `error_reason`、`error_detail` | `text NOT NULL DEFAULT ''` | 第 5.6、5.7 节的原因，说明不超过 256 字节 |
| `report_version`、`report_due_at` | `bigint NOT NULL DEFAULT 0`、`timestamptz` | 回报内容每次变化时加 1，`report_due_at` 非空表示待回报，只在 `upgrading`、`settled` 出现 |

索引：`pk_ota_device_module (id)`；`uk_ota_device_module_tenant_id_device_id_module (tenant_id, device_id, module)`；`idx_ota_device_module_tenant_id_product_id (tenant_id, product_id)`；`idx_ota_device_module_tenant_id_job_id (tenant_id, job_id, device_id) WHERE job_id IS NOT NULL`；`idx_ota_device_module_tenant_id_package_id (tenant_id, package_id) WHERE package_id IS NOT NULL`；`idx_ota_device_module_report_due_at (report_due_at) WHERE report_due_at IS NOT NULL`。

表的 `fillfactor` 为 80。稳态写入只改次序键，不涉及索引列，可以走 HOT 更新。新模块先以空版本和最小的次序键（0、Unix 纪元、全零 UUID）按 `device_id, module` 的次序插入，再以同一次序加锁处理，两个副本并行处理同一批设备时不会互相等待：

```sql
INSERT INTO ota_device_module (id, tenant_id, device_id, product_id, module, version_epoch, version_time, version_mid, …)
SELECT … WHERE (SELECT count(*) FROM ota_device_module WHERE tenant_id = ? AND device_id = ?) < 20
ON CONFLICT (tenant_id, device_id, module) DO NOTHING
```

20 个模块的上限按提交前的计数判断，同一设备并发上报多个新模块时可能超出几个，只用于防止设备写入无限多的模块名，不要求精确。

### 8.5 其他表与平台任务

- `ota_tenant_usage`：每租户一行，`firmware_storage_bytes bigint`、`package_count integer`，均不小于 0，`uk_ota_tenant_usage_tenant_id (tenant_id)`。增加时条件更新并比较限额，`firmware_storage_bytes` 超限返回 `QUOTA_EXCEEDED`，metadata 为 `quota=firmware_storage_bytes_per_tenant` 与 `limit`。`package_count` 上限为固定值 1000，防止大量极小的升级包绕过字节配额，超限返回 `OTA_PACKAGE_LIMIT_EXCEEDED`。
- `ota_task`：`pkg/lro` 迁移，只有 `verify` 一种任务，不登记实时推送，进度由升级包状态表达。
- `mq_outbox`：`pkg/mq` 迁移。各消费者都按状态或版本去重，不建 `mq_inbox`。
- 没有按月分区的表。升级历史在 `ota_log`，不在 PG 保存。

账号为 `ota_migrator`、`ota_app`、`ota_platform`、`ota_purge`。`ota_app` 对 `ota_package`、`ota_job`、`ota_device_module` 没有 `TRUNCATE`，对 `ota_device_module` 没有 `DELETE`。平台任务按 PG-28 登记，只授予列级 `SELECT`，取得候选后切回应用账号逐租户加锁：

| 平台任务 | 读取的列 | 周期 |
|---|---|---|
| 回报 | `ota_device_module (tenant_id, id, report_due_at)` | 500 ms |
| 释放 | `ota_job (tenant_id, id, release_pending, ended_at, state)` | 1 s |
| 对象与软删除清理 | `ota_package (tenant_id, id, object_sweep_at, deleted_at)` | 1 min |
| 任务清理 | `ota_task (tenant_id, id, state, end_time, progress_time)` | 1 h |
| 用量与占用采样 | `ota_tenant_usage (tenant_id, firmware_storage_bytes)`、`ota_device_module (job_id)` | 按请求、15 s |

审计按选主租约汇总，取得与释放租约各写一条，登记到 PG-28 的受控例外清单。

### 8.6 归档 `ota_log`

表由 data 的 schema 管理器创建，列与查询见[数据面增量](p4-dataplane.md)。每条 `OtaModuleRecord` 一行，不更新，主键 `(ts, mid)`，`ts` 取 `DeviceEvent.event_time`，`mid` 取 outbox 记录 ID。字段与列的对应见第 10.1 节。

## 9. API

### 9.1 北向方法

proto 位于 `api/proto/iot/ota/v1/`，包名 `iot.ota.v1`。主体类型均为 USER 与 APP，变更类方法 `audit: true`。创建与自定义方法带可选的 `request_id`，与其他服务相同，只接受、不去重，去重由 apigw 按 `Idempotency-Key` 完成。两个签发地址的方法的响应含短期地址，不保存响应体，同一键的重复请求返回 `CONFLICT`。

| 方法 | HTTP | 权限码 | 说明 |
|---|---|---|---|
| `OtaPackageService.CreateOtaPackage` | `POST /api/v1/otaPackages` | `ota:package:create` | `body: ota_package`，返回 `UPLOADING` 的资源 |
| `GenerateOtaPackageUploadUrl` | `POST /api/v1/{name=otaPackages/*}:generateUploadUrl` | `ota:package:create` | 返回 `upload_url`（`SENSITIVITY_SECRET`）、`headers`、`expire_time` |
| `CompleteOtaPackage` | `POST /api/v1/{name=otaPackages/*}:complete` | `ota:package:create` | 返回 `CHECKING` 的资源，客户端轮询 `Get` |
| `GetOtaPackage`、`ListOtaPackages` | `GET /api/v1/{name=otaPackages/*}`、`GET /api/v1/otaPackages` | `ota:package:read` | 列表支持 `page_size` ≤ 500、`page_token`、`skip`，过滤 `product`、`module`、`version`、`state` 等值，按创建时间倒序 |
| `UpdateOtaPackage` | `PATCH /api/v1/{ota_package.name=otaPackages/*}` | `ota:package:update` | `update_mask` 只允许 `display_name`、`description` |
| `DeleteOtaPackage` | `DELETE /api/v1/{name=otaPackages/*}` | `ota:package:delete` | 携带 `etag` |
| `GenerateOtaPackageDownloadUrl` | `POST /api/v1/{name=otaPackages/*}:generateDownloadUrl` | `ota:package:download` | 控制台下载，15 分钟有效，用 `oss.public_endpoint` 签发，写审计 |
| `OtaDeviceModuleService.ListOtaDeviceModules` | `GET /api/v1/{parent=devices/*}/otaModules` | `ota:deviceModule:read` | 最多 20 条，不分页 |
| `OtaSigningKeyService.ListOtaSigningKeys` | `GET /api/v1/otaSigningKeys` | `ota:signingKey:read` | 返回 `key_id`、PKIX PEM 公钥、状态 |

`OtaPackage` 字段：`name`、`product`、`product_key`（只读）、`module`、`version`、`base_version`、`kind`（只读，`FULL` 或 `DIFF`）、`display_name`、`description`、`size_bytes`、`sha256`（64 位小写十六进制）、`md5`（只读）、`sign_method`（`SHA256`、`MD5`，默认 `SHA256`）、`signing_key`（可选）、`state`、`check_error`、`download_protocols`（只读）、`upload_expire_time`、`verify_time`、`create_time`、`update_time`、`etag`。`product`、`version`、`size_bytes`、`sha256` 创建时必填，除 `display_name`、`description` 外创建后不可修改。

`OtaDeviceModule` 字段：`module`、`version`、`version_time`、`revision`、`upgrade{job, package, source_version, target_version, state, step, start_time, deadline_time, error_reason}`，没有升级时 `upgrade` 为空。

升级包属于产品，不受部门数据范围约束。`ListOtaDeviceModules` 先以 `ResolveDeviceTargets(device_ids=[id], scope=调用者范围, require_current_scope=true)` 判定设备可见，不可见、不存在与跨租户都返回 `OTA_DEVICE_NOT_FOUND`。该方法不在[资源授权](p4-iam.md)覆盖的操作中，`scope` 只填数据范围，不填 `subject`、`role_codes` 与 `action`。

### 9.2 批量升级的任务参数

创建入口只有 command 的 `CreateJob`，类型 `ota_upgrade`，除 `command:job:create` 外另需 `ota:package:deploy`。操作参数由本文定义：

| 参数 | 取值 | 默认 |
|---|---|---|
| `ota_package` | 资源名，必填 | — |
| `purpose` | `DEPLOY`、`VERIFY`。`VERIFY` 只接受不超过 20 台的设备列表，不允许灰度阶段、时间窗口与持续型，见 [Jobs](p4-jobs.md) 第 5.13 节 | `DEPLOY` |
| `allow_downgrade` | 是否允许降级或无法比较的版本 | `false` |
| `source_versions` | 最多 50 个，逐字节匹配当前版本 | 空，不限制 |
| `download_protocol` | `HTTPS`、`MQTT` | `HTTPS` |
| `url_ttl` | 1～167 小时 | 24 小时 |
| `ext_data` | JSON 对象，不超过 4 KiB，原样下发 | 空对象 |

### 9.3 内部方法

`iot.ota.v1.InternalService`，`auth.internal=true`，仅 SERVICE 主体，权限码与调用方见共享契约 §4.3、§4.4。

| 方法 | 请求 | 响应 |
|---|---|---|
| `GetUpgradePackage` | `tenant_id`、`package_id` | `product_id`、`product_key`、`module`、`version`、`kind`、`base_version`、`size_bytes`、`state`、`download_protocols[]`。不存在返回 `OTA_PACKAGE_NOT_FOUND` |
| `PrepareUpgrades` | `tenant_id`、`job_id`、`package_id`、`purpose`、`allow_downgrade`、`source_versions[]`、`download_protocol`、`url_ttl`、`ext_data_json`、`items[1..100]{execution_id, attempt, device_id, message_id, deadline_time}`，同一批内 `device_id` 不重复 | 同序 `results[]{execution_id, outcome, reason, conflict_job_id, payload}` |
| `BatchGetTenantUsage` | `tenant_ids[1..100]`，消息定义在 `iot.common.v1` | 逐租户的 `map<string,int64>`，只有键 `firmware_storage_bytes_per_tenant` |

本服务调用：`iam.BatchGetTenantQuotas`、`product.ResolveProductConfig`、`device.ResolveDeviceTargets`、`command.ReportJobExecutions`，以及三个编排者的 `ResolvePurge` 与 `ReportPurge`。前三个都不在设备消息处理路径上。`ReportJobExecutions` 由后台循环调用。

### 9.4 错误

| reason | gRPC code | 场景 |
|---|---|---|
| `OTA_PACKAGE_NOT_FOUND`、`OTA_PRODUCT_NOT_FOUND`、`OTA_DEVICE_NOT_FOUND` | `NOT_FOUND` | 不存在、已删除、跨租户或不可见 |
| `OTA_PACKAGE_DUPLICATED` | `ALREADY_EXISTS` | 同一标识的升级包已存在 |
| `OTA_PACKAGE_STATE_INVALID` | `FAILED_PRECONDITION` | 当前状态不允许该操作，metadata `state` |
| `OTA_PACKAGE_UPLOAD_INVALID` | `FAILED_PRECONDITION` | 上传对象缺失或与声明不符，metadata `rule` |
| `OTA_PACKAGE_IN_USE` | `FAILED_PRECONDITION` | 有未结束的任务引用，metadata `job` |
| `OTA_PACKAGE_LIMIT_EXCEEDED` | `RESOURCE_EXHAUSTED` | 升级包数达到 1000 |
| `OTA_SIGNING_KEY_UNAVAILABLE` | `FAILED_PRECONDITION` | 指定的密钥没有私钥，或已签名升级包的密钥已移除 |
| `OTA_DOWNLOAD_PROTOCOL_UNSUPPORTED` | `FAILED_PRECONDITION` | 超过 16 MiB 的升级包不能用 MQTT 下载 |
| `OTA_JOB_ENDED` | `FAILED_PRECONDITION` | 任务已结束 |

格式错误用 `INVALID_ARGUMENT`，etag 不符用 `CONFLICT`。取不到配额限额时创建返回 `UNAVAILABLE`。`iot.ota.v1` 是新包，没有兼容性负担。

## 10. 事件

### 10.1 生产

| Stream | subject | ce-type | 消息体 | 幂等键 |
|---|---|---|---|---|
| `EVENTS_{p}` | `iot.evt.{p}.ota.{tenant}.{pid}` | `iot.ota.module.recorded.v1` | `DeviceEvent{type=OTA_MODULE, ota_module}` | outbox 记录 ID |
| `TASKS` | `task.ota.verify` | `pkg/lro` 约定 | `TaskStep` | outbox 记录 ID |
| `AUDIT` | `audit.ota.<entity>.<action>` | `iot.audit.record.created.v1` | `AuditRecord` | 审计记录 ID |
| core | `iot.down.{node}` | `iot.connector.downlink.requested.v1` | `DownlinkMessage{kind=SYSTEM_REPLY}` | 每次应答新 mid |

`OtaModuleRecord` 的字段与 `ota_log` 的列：

| 字段 | 类型 | `ota_log` 列 | 说明 |
|---|---|---|---|
| `module = 1` | string ≤ 64 | `module` | |
| `revision = 2` | int64 ≥ 1 | `revision` | 同一设备同一模块严格递增 |
| `version = 3`、`previous_version = 4` | string ≤ 64 | `to_version`、`from_version` | 设备实际运行的版本，变化后与变化前。占用结束而版本未变时两者相同 |
| `job_id = 5`、`execution_id = 6`、`attempt = 7` | uuid、uuid、int32 | 同名 | 占用结束时填写，否则为空与 0 |
| `target_version = 8` | string ≤ 64 | 同名 | 占用结束时填写 |
| `result = 9` | enum | `state` | `SUCCEEDED`、`FAILED`、`EXPIRED`、`RELEASED`，未指定表示只有版本变化。列值为对应的小写，未指定时为空。列 `kind` 由它推出：未指定为 `version_changed`，其他为 `upgrade_finished` |
| `error_reason = 10` | string ≤ 64 | 同名 | 第 5.6、5.7 节的失败原因 |

由设备上报引起的记录，`event_time` 与 `receive_time` 取原事件的 `receive_time`。接管过期占用、释放占用时两者取处理时刻。

### 10.2 消费

| durable | 过滤 | 模式 | AckWait / 处理超时 | MaxDeliver | MaxAckPending | 幂等依据 |
|---|---|---|---|---:|---:|---|
| `ota-report` | `iot.evt.*.req.ota.>` | 批量，64 条或 20 ms，每分区并发 2 | 30 s / 10 s | 20 | 1024 | 模块行次序键 |
| `ota-firmware` | `iot.evt.*.req.firmware.>` | 逐条，全部分区合计并发 256 | 30 s / 10 s | 3 | 512 | 只读 |
| `ota-dom-command` | `dom.command.job.changed` | 逐条，并发 1 | 30 s / 10 s | 20 | 256 | `job_revision` |
| `ota-dom-purge` | `purge_requested` 三个 subject | `pkg/purge` | `pkg/purge` | `pkg/purge` | `pkg/purge` | 清理任务状态 |
| `ota-task-verify` | `task.ota.verify` | `pkg/lro`，并发 2 | 180 s / 120 s | 12 | 8 | 任务步骤号，12 次投递退避约 15 分钟，等待对象存储恢复 |

- `ota-report` 与 `ota-dom-command` 的 20 次投递按 MQ-49 退避合计约 30～60 分钟，覆盖 PostgreSQL 主备切换。进入 DLQ 后都可以重放：前者由次序键去重，后者由 `job_revision` 去重。丢失一条任务结束事件会让升级包长期无法删除，所以必须能补回。
- `ota-report` 一批可能含多个租户，按租户分组，每组一个事务，组间互不影响。同一批内同一模块行的多条事件按次序键排序后在内存中依次应用，最后写一次。
- 消费设备请求前核对 ce-source 为 `/iot/processor`、`type=REQUEST`、`topic` 与 `params` 可解析。不符合的按永久错误进入 DLQ。
- 不认识的 ce-type 确认并计为跳过（MQ-51）。

## 11. 配置

前缀 `IOT_OTA_`，密钥经 `*_FILE` 注入。`app`、`grpc`、`db`、`db_platform`、`migrate`、`nats`、`leader`、`outbox`、`principal_token`、`service_token`、`pagination` 沿用各服务的结构，`quota_cache` 见[配额与计量](p4-quota.md)，`purge` 见[清理与注销](p4-purge.md)。本服务专有的如下：

| 配置项 | 默认 | 范围 | 说明 |
|---|---|---|---|
| `db.max_conns` / `db_platform.max_conns` | 16 / 2 | — | 每副本 |
| `oss.request_timeout` | 30 s | ≤ 5 min | 32 MiB 范围读取约需 0.3 s，留出慢盘余量 |
| `oss.public_endpoint` | 必填 | 生产必须 `https` | 上传与控制台下载 |
| `cdn.endpoint` | 空 | 空或 `https` | 设备下载地址的域名 |
| `signing.active`、`signing.keys.<kid>` | 必填 | kid 见第 5.3 节 | 至少一把含私钥 |
| `file_token.key`、`file_token.previous_key` | 必填、空 | ≥ 32 字节 | 下载令牌的 HMAC 密钥 |
| `firmware.bytes_per_second` | 8 MiB | 1 MiB～64 MiB | 每副本分片总速率 |
| `firmware.tenant_bytes_per_second` | 4 MiB | ≤ 上一项 | 每租户每副本 |
| `firmware.connection_bytes_per_second` | 2 MiB | ≤ 上一项 | 每连接每副本 |
| `firmware.cache_bytes` | 256 MiB | 16 MiB～1 GiB | 块缓存 |
| `internal.callers` | `command`：`ota:upgradePackage:resolve`、`ota:upgrade:prepare`；`data`：`ota:tenantUsage:read` | 只允许这两个服务 | 调用方白名单 |

上传期限、回报间隔、清理周期等没有按环境调整的需求，写为常量。

## 12. 容量评估

### 12.1 负载推导

基线为 M1：10 万设备，单设备平均 1 个模块，重连尖峰 1700 台/秒。

| 项 | 数值 | 来源 |
|---|---|---|
| 版本上报 | 尖峰 1700 条/秒 | 推算，每次上线每模块一条 |
| 模块行更新能力 | 约 2.1 万行/秒 | 实测，见第 12.3 节。是尖峰的 12 倍 |
| 批量升级 | 10 万台 2 小时：放行 14 台/秒，进度与查询约 170 条/秒，终态 14 条/秒 | 推算，每台约 12 条上报 |
| `PrepareUpgrades` | 平台上限 3600 台/分钟，即 60 台/秒。单个任务每秒 1 次，每次不超过 60 台；多个任务同时放行时每个任务每秒至多 1 次 | 共享契约 §11 的平台总速率 |
| 进度与查询的事件流量 | 170 条/秒 × 约 1 KiB = 170 KiB/s | 推算。高于数据面分给单租户 `control` 类请求的 32 KiB/s，256 MiB 的突发额度约 32 分钟用完 |
| `OtaModuleRecord` | 首次上线每台 1 条，10 万台约 90 MB；升级期间约 14 条/秒 | 推算 |
| 模块行存储 | 100 万设备 × 1.5 个模块 × 402 字节 ≈ 0.6 GB，按更新膨胀 2 倍计 1.2 GB | 行宽实测，数量假设 |
| 连接数 | 每副本 18，2 副本 36 | 配置 |

**请求额度**。限速由 processor 执行，数值见[数据面](p4-dataplane.md)第 7.2 节：

- 进度与升级查询使用 `control` 额度。单租户大批量升级会把它用尽，此后进度上报被丢弃，升级查询得到 429。前者只影响显示，后者由设备退避后重发。
- 版本上报不占 `control` 额度，使用独立的 `version` 额度：单租户 16 KiB/s、突发 128 MiB，每条计 1 KiB，超出时丢弃。丢失版本上报会把已成功的设备判为超时，并可能错误触发失败率暂停。
- 一次升级每台设备只多一条版本上报。放行速率为默认的 1000 台/分钟时，百万台的任务也不会用尽 `version` 额度。一个租户按平台上限 3600 台/分钟连续放行时，约 50 分钟、18 万台后用尽（推算），更大的批次应降低速率。
- 重新上线时丢失的上报还有一次补救：command 在设备上线 5 秒后重新通知，设备发现当前版本已是目标版本，会重新上报版本（协议 §8.2）。

### 12.2 分片下载

2 个副本合计 16 MiB/s，约为现有 `iot.down` 流量 4 MiB/s 的 4 倍。全部设备集中在一个接入节点时，该节点的下行待处理上限 64 MiB 可以容纳 4 秒的总流量，不会触发丢弃（推算）。

| 场景 | 推算 |
|---|---|
| 1000 台 × 1 MiB，64 KiB 一片 | 16000 次成功请求，EVENTS 约 16 MiB。单租户 8 MiB/s 时最快约 128 秒，多租户 16 MiB/s 时约 64 秒 |
| 单台设备 | 每片往返 100～300 ms，串行 16 片约 2～5 秒。依据[改动记录 0196](../0196-data-plane-throughput-optimization.md) 实测的接入提交与 processor 处理时延 |
| 稳态上限 | 由 processor 的分片请求额度决定：平台约 82 次/秒，即 64 KiB 一片时 5.1 MiB/s，单租户约 20 次/秒，即 1.3 MiB/s。突发额度为单租户 16384 次，恰好容纳上一行的 1000 台 |
| 被限速的重试 | 重试同样消耗请求额度，额度用尽后单租户降到约 20 次/秒。两个副本 2 秒内可持续为一个租户提供 16 MiB，SDK 每台设备至多 2 个在途分片（128 KiB）。MQTT 下载的任务把 `max_in_flight` 设在 100 以内时，在途请求合计 12.5 MiB，等待不超过 2 秒，基本不产生 429 |
| 每副本内存 | 块缓存 256 MiB，在途 256 × 128 KiB = 32 MiB，合计预留 1 GiB |

首个瓶颈是 core NATS 与 connector 的下行带宽，不是数据库或对象存储。增加副本会按比例提高总速率，因此副本数固定配置，不按 CPU 自动伸缩。超过 16 MiB 的升级包只能用 HTTPS。

### 12.3 实验依据

| 实验 | 结果 | 环境 |
|---|---|---|
| 预签名 PUT 绑定 `x-amz-checksum-sha256`，1 MiB、256 MiB、1 GiB | 内容不符返回 400 且不产生对象。上传成功后用同一地址写入其他内容返回 400，原对象不变。`HEAD` 返回一致的 SHA-256。1 GiB 上传 7.3 秒 | 单机 SeaweedFS 4.52，2 核 2 GiB |
| 1 GiB 按 32 MiB 范围读取，每段保存并恢复 SHA-256 与 MD5 状态 | 摘要正确，合计 7.0 秒，单段最长 0.26 秒 | 同上 |
| 签名时间取整点后两次签发下载地址 | 地址逐字节相同，可下载 | 同上 |
| 删除对象后再次使用上传地址 | 200，对象重新出现。这是第 5.2 节二次清理的依据 | 同上 |
| 身份只授予 `*/ota/*` 前缀的 `Read`、`Write` | 其他前缀与列举被拒，删除允许 | 同上 |
| 模块行批量更新，每事务 64 行，20 万行 | 单连接约 2.1 万行/秒，每行含索引 402 字节 | PostgreSQL 17.11，2 核，同步提交 |
| `fw_version_key` 的等值与范围条件，应用账号，强制 RLS | 走 `(tenant_id, fw_version_key)` 索引条件，10 万设备租户命中 2 万行用时 28 ms | 同上 |

以上只证明机制成立，不代表生产集群的性能。分片流量对指令时延的影响、多网关 SeaweedFS 集群的上传核对时间、真实 CDN 厂商的缓存与回源行为都尚未验证，列入第 17 节。

## 13. 可靠性

### 13.1 依赖故障

| 故障 | 影响 | 处置 |
|---|---|---|
| PostgreSQL 不可用 | 上报积压在 EVENTS，准备升级返回 `UNAVAILABLE` | 消费者退避重投，约 30～60 分钟后转入死信，恢复后重放，次序键保证结论不变。就绪检查失败 |
| NATS 不可用 | 收不到上报，不能应答 | 回报不经 NATS，继续进行。outbox 保留记录 |
| 对象存储不可用 | 分片应答 503，上传与核对暂停 | 通知与 `firmware/get` 不受影响，签发地址只做本地计算。核对任务退避约 15 分钟后失败 |
| command 不可用 | 判定结果积压在模块行 | 设备可以继续下载、上报与查询。`IotOtaReportStalled` 告警，恢复后自动发送 |
| ota 整体不可用 | 任务停在排队，设备查询与分片无应答 | 时间超过执行超时时，已成功的设备会被 command 记为 `TIMED_OUT` 并可能触发暂停。恢复后 `ota_log` 仍记录实际结果。还有重试次数的设备在任务恢复后得到 `ALREADY_APPLIED`，没有的保持 `TIMED_OUT`，新建任务时得到 `ALREADY_APPLIED` |
| iam 不可用 | 有缓存的限额继续使用，从未取到时创建升级包返回 `UNAVAILABLE` | 与共享契约 §9.1 一致 |
| product 或 device 不可用 | 创建升级包、查看设备模块失败 | 不影响进行中的升级 |

### 13.2 提交点与重投

| 时刻 | 之后崩溃或重投的结果 |
|---|---|
| 版本或进度事务提交，消息未确认 | 重投时次序键相等，忽略。`firmware/get` 再次应答，设备按 `id` 识别 |
| 判定提交，尚未回报 | `report_due_at` 已持久化，新的持有者接续发送 |
| command 已接受回报，占用未清除 | 重发一次，得到 `APPLIED` 或 `CONFLICT` 后清除 |
| 占用提交，`READY` 响应丢失 | command 保留名额，在执行截止前以同一尝试重做，未判定时得到 `READY` 与新地址，已判定时等待回报 |
| 占用提交后 command 崩溃，未发送通知 | command 恢复后重新准备。设备主动查询也能取到升级 |
| 回报已发送，应答返回前占用被新的执行接管 | 应答按执行、尝试与 `report_version` 匹配，更新 0 行，新的占用不受影响 |
| 设备已成功且已回报，延迟的 `PrepareUpgrades` 才到 | 截止内且无其他占用时得到 `ALREADY_APPLIED`，过期时不得新建占用。command 的执行已是终态，条件更新不生效 |
| 任务结束提交，尚未释放完 | `release_pending` 保留，新的持有者继续 |
| `verify` 任务任一步骤提交后 | 步骤号去重，从已提交偏移继续 |
| 删除升级包提交，对象未删除 | `object_sweep_at` 到期后重复删除，对象不存在也视为成功 |
| 同一上报重投两次且乱序到达 | 三元组次序键只接受最大的一条，中间的旧版本不会写回 |
| 上报在设备被清理之后才处理 | 会重新建出一行，不含敏感内容，租户注销时按 `tenant_id` 清除 |

### 13.3 超时与重试

| 调用 | 超时 | 重试 |
|---|---|---|
| 北向请求 | 5 s | 不重试，apigw 处理 `Idempotency-Key` |
| `PrepareUpgrades` | 3 s，锁等待 1 s | 由 command 重试 |
| `ReportJobExecutions` | 3 s | 循环退避，上限 30 s |
| 分片读取对象存储 | 5 s | 1 次，仍失败应答 503 |
| 用量与配额读取 | 2 s | 按 `pkg/grpcx` 默认 |

PostgreSQL 按时间点恢复后，模块行的 `revision` 可能小于 device 已应用的值，新的版本变化会被 device 忽略。恢复流程须在放开流量前执行 `UPDATE ota_device_module SET revision = revision + 1000000`（分批、逐租户、写审计），步骤写入 runbook `restore-revision.md`。恢复点之后结束的任务在 `ota_job` 中仍为 `active`，它的占用不会随任务结束而释放，在各自的截止时间之前，对这些设备的新升级会一直得到 `SKIPPED` 而被推迟。因此随后由 command 执行 `command job republish --since <恢复点>`，重新发布这些任务的 `dom.command.job.changed`，`ota-dom-command` 据此补齐 `ota_job` 并释放占用。

## 14. 安全

| 方面 | 设计 |
|---|---|
| 认证与授权 | 北向由 apigw 换发内部主体令牌，拦截器校验权限码。内部方法核对签发者、受众与 `internal.callers` |
| 租户隔离 | 全部表强制 RLS。租户取自主体或事件头，对象键以租户开头并由 `pkg/oss` 校验 |
| 对象级权限 | `ListOtaDeviceModules` 按调用者数据范围核对设备。升级包、签名公钥是租户级与平台级资源 |
| 敏感数据 | 签名私钥与令牌密钥只在内存。预签名地址、`fileId`、`upload_url` 不写日志与追踪，日志中只记升级包 ID |
| 出站 | 只访问部署内的对象存储与内部服务，没有用户指定的地址，不需要 `pkg/egress` |
| 审计 | 升级包创建、签发上传与下载地址、完成、修改、删除、状态转为已验证。逐台升级结果在 `ota_log`，不写审计（SEC-120） |

平台签名证明的是「由本平台核对过摘要，且由有权限的用户创建」，不证明固件没有缺陷，这由测试设备验证与灰度承担。

| 类别 | 威胁 | 对策与剩余风险 |
|---|---|---|
| 伪装 | 攻击者向设备伪造升级通知 | 设备用内置公钥验证签名。不验证签名或使用 `MD5` 包的设备没有这层保护 |
| 伪装 | 用旧的合法签名冒充新版本、其他产品或整包 | 签名绑定产品、模块、目标版本、源版本与大小。设备仍应拒绝低于当前版本的通知，除非业务允许降级 |
| 篡改 | 核对之后替换对象内容 | 上传地址绑定 SHA-256，其他身份没有写权限，设备再次核对摘要 |
| 篡改 | 设备伪造版本或进度 | 只影响自己的模块行。身份取自连接认证，子设备取自网关已登录会话 |
| 抵赖 | 否认下发过有问题的固件 | 创建与任务操作有审计，升级包记录密钥、摘要与验证任务 |
| 信息泄露 | 猜测或借用 `fileId`、跨租户下载 | 128 位 HMAC 绑定租户与设备，常量时间比较。有效期内的 HTTPS 地址可被转发，内容仅限该升级包 |
| 拒绝服务 | 大量分片请求、无限模块名、极小升级包 | 三级限速与 429、每设备 20 个模块、每租户 1000 个升级包与字节配额 |
| 权限提升 | 用验证任务绕过批量升级的限制 | 用途为 `VERIFY` 的任务限 20 台，仍需 `ota:package:deploy` |
| 权限提升 | 取得 ota 的 NATS 凭据后冒充其他来源下发 | NATS 按 subject 授权，不能区分 `DownlinkKind`，connector 按 ce-source 的核对只能发现误用。凭据按部署单元独立，网络策略限制来源。持有签名私钥的进程失陷等同于固件供应链失陷，按密钥泄露处理 |

## 15. 监控告警

### 15.1 指标

| 指标 | 类型 | 标签 |
|---|---|---|
| `iot_ota_module_events_total` | counter | `kind`（`inform`、`progress`、`query`）、`result`（`applied`、`duplicate`、`stale`、`ignored`、`invalid`、`module_limit`、`error`） |
| `iot_ota_settlements_total` | counter | `result`（`succeeded`、`failed`、`expired`、`released`）、`reason` |
| `iot_ota_version_regressions_total` | counter | — |
| `iot_ota_prepare_items_total` | counter | `outcome`、`reason` |
| `iot_ota_occupied_modules` | gauge | — |
| `iot_ota_reports_total` | counter | `result`（`applied`、`conflict`、`not_found`、`error`） |
| `iot_ota_report_oldest_seconds` | gauge | — |
| `iot_ota_query_sli_total` | counter | `result`（`good`、`bad`），应答发布时刻距 `receive_time` 不超过 3 秒为 `good` |
| `iot_ota_package_checks_total`、`iot_ota_package_check_duration_seconds` | counter、histogram | `result`（`passed`、`mismatch`、`missing`、`error`） |
| `iot_ota_firmware_requests_total` | counter | `code`（`200`、`460`、`6400`、`6401`、`429`、`503`、`expired`） |
| `iot_ota_firmware_bytes_total` | counter | — |
| `iot_ota_firmware_throttled_total` | counter | `scope`（`connection`、`tenant`、`replica`） |
| `iot_ota_firmware_cache_requests_total` | counter | `result`（`hit`、`miss`） |
| `iot_ota_signing_unavailable_total` | counter | `stage`（`prepare`、`query`、`check`） |
| `iot_ota_quota_rejections_total`、`iot_ota_internal_calls_total` | counter | `quota`；`caller`、`method`、`result` |

标签不含租户、设备、升级包与任务 ID。span 名称为 `ota.module.apply`、`ota.upgrade.prepare`、`ota.report.dispatch`、`ota.firmware.read`、`ota.package.verify`，属性带 `tenant_id`、`job_id`、`package_id`。看板为 `deploy/observability/grafana/dashboards/iot-ota.json`，分为接口、上报与判定、准备升级、回报积压、分片下载、升级包核对六组。

### 15.2 告警与 SLO

runbook 位于 `docs/ops/runbooks/ota/`，文件名为告警名的 kebab-case。

| 告警 | 条件 | 持续 | 级别 |
|---|---|---|---|
| `IotOtaReportStalled` | `max(iot_ota_report_oldest_seconds) > 300` | — | critical |
| `IotOtaDeadLetter` | 任一 `ota-*` 消费者新增死信，或 outbox 有隔离记录 | — | critical |
| `IotOtaOutboxStalled` | `max(iot_mq_outbox_lag_seconds{svc="ota"}) > 60` | — | critical |
| `IotOtaSigningUnavailable` | `increase(iot_ota_signing_unavailable_total[5m]) > 0` | — | critical |
| `IotOtaPackageCheckMismatch` | `increase(iot_ota_package_checks_total{result=~"mismatch\|missing"}[15m]) > 0`。存储接收时已校验摘要，出现即说明存储异常 | — | warning |
| `IotOtaFirmwareThrottled` | 分片请求中 429 占比高于 20% | 15 min | warning |
| `IotOtaFirmwareStorageErrors` | 分片请求中 503 占比高于 5% | 5 min | warning |
| `IotOtaInternalCallsDenied` | 5 分钟内有内部调用被拒绝 | — | warning |

任务级的失败率暂停是租户的业务结果，由 command 经实时推送与审计告知用户，平台不为此设置告警。

| SLI | 目标 | 说明 |
|---|---|---|
| 北向可用性 | 99.9% / 30 天 | 排除 `InternalService`，错误码范围同其他服务 |
| 升级查询在 3 秒内应答 | 99% / 30 天 | `iot_ota_query_sli_total` |

预算告警为 `IotOtaAvailabilityBudgetBurn` 与 `IotOtaQueryLatencyBudgetBurn`，各有 runbook。另有操作类 runbook `signing-key-rotation.md`、`signing-key-compromise.md`、`restore-revision.md`。

`/readyz` 检查 PostgreSQL 与 NATS。对象存储不纳入就绪条件，它不可用时查询与判定仍应继续。

## 16. 包结构

```text
services/ota/
  cmd/ota/              serve、migrate、version
  conf/                 配置、默认值与校验
  server/               装配、连接、消费者、选主循环
  internal/biz/pkgs/    升级包状态机、上传核对规则、配额
  internal/biz/module/  模块行状态机：次序键、上报、准备升级、回报、释放
  internal/biz/sign/    签名密钥集，调用 protocol/ota 的签名输入
  internal/biz/chunk/   下载令牌、分片范围计算
  internal/service/     gRPC 与消费者
  internal/data/        仓储、对象存储、lro 步骤、下游客户端、migrations
  internal/observe/     指标
protocol/ota/           签名输入、验签、升级通知参数的结构与上限（只用标准库）
```

模块行状态机写成纯函数：输入当前行、事件或准备请求与当前时间，输出新行、结论与要写的记录。并发与持久化只在 data 层处理，全部迁移可以用表驱动测试覆盖。

`pkg` 的改动：上传地址绑定 SHA-256、`Head` 返回摘要与 `GetRange` 由[设备数据与文件](p4-device-ops.md)加入 `pkg/oss`，本服务直接使用。本专题在 `pkg/oss` 新增 `PresignGetAt(ctx, key, signedAt, expires)`，在 `pkg/ratelimit.Local` 新增 `ReserveN(key, limit, n, maxWait)`，后者返回需要等待的时长与撤销函数，超过上限时不占用额度。三个令牌桶依次预约，后面的桶拒绝时撤销前面已成功的预约。`GetRange` 除分片下载外还用于升级包核对，单次最大 32 MiB。

## 17. 测试策略

| 层次 | 用例 |
|---|---|
| 单元：签名 | 第 5.3 节两组向量；逐个改变 7 行中的任一行后验签失败；`MD5` 包不产生签名；kid 缺失、公私钥不配对拒绝启动 |
| 单元：令牌 | 第 6.7 节向量；换租户、换设备、改长度、改过期时间、截断、旧密钥与未知密钥；fuzz 解析 |
| 单元：模块状态机 | 第 5.6、5.7、6.2 节每一行一个用例；当前版本等于本任务目标，但模块正被其他任务升级到另一版本时，得到 `MODULE_OCCUPIED` 而不是 `ALREADY_APPLIED`；次序键的重复、旧会话、同毫秒；差分包三种版本；先判定者生效；所有迁移与非法迁移 |
| 单元：地址 | 同一小时相同、跨小时不同、167 小时上限、剩余有效期不少于 `url_ttl` |
| 集成：PostgreSQL | 迁移与约束的反例；RLS 隔离；16 个连接并发准备同一设备只有一个 `READY`；准备与任务结束并发后无残留占用；两个事务并发首次写入同一 `ota_job` 不死锁；回报的应答晚于新占用到达时不清除新占用；配额并发不超发；两个副本并行处理同一设备的乱序上报 |
| 集成：对象存储 | 内容不符、重复上传、删除后重传再清理、1 GiB 核对、任务中途被杀后续算、访问其他前缀被拒 |
| 集成：消息 | 每个 durable 重投、永久错误进 DLQ、滚动停机。逐一在第 13.2 节各提交点后杀进程 |
| 契约 | `PrepareUpgrades`、`ReportJobExecutions` 与 command 的双向样例，`OtaModuleRecord` 与 device、data-writer 的样例（TEST-37） |
| device | [device 设计](device.md) §5.5.7 每个版本序样例在 SQL 上的六种运算符；应用账号 EXPLAIN 走索引；旧 `revision` 不覆盖；非法版本串的键为空 |
| 越权 | 他租户升级包、设备、任务 ID；非 `ALL` 范围查看设备模块；缺 `ota:package:deploy` 创建升级任务；`command`、`data` 之外的服务调用内部方法 |
| e2e | 验证任务、批量升级、差分包、MQTT 下载、子设备升级、烧写后回滚、取消任务后重新升级。使用模拟器真实下载与验签 |
| 性能 | G6 的 1000 台分片下载，同时以 100 条/秒下发指令，比较有无下载时的 P99；接入一个真实 CDN 或同类反向代理，核对完整 URL 缓存命中与回源 `Host` |

失败率熔断演练由[验收设计](p4-acceptance.md)定义阈值与判定，ota 侧提供：注入 30% 烧写失败时每台失败在 2 秒内回报；暂停后不再产生新的占用；已占用的升级继续到终态。

## 18. 部署、发布与回滚

### 18.1 部署单元与登记位置

一个 Deployment，2 个副本，请求 1 核 / 1 GiB，限制 2 核 / 1 GiB，`GOMEMLIMIT=800MiB`，退出宽限 150 秒（等待核对步骤），PDB 保留 1 个可用。gRPC 9000，管理端口 9090。

下表各项随首次使用它们的能力任务提交，对应关系见第 20 节，否则全栈联调会被拒绝访问。OT-14 只做 Helm 渲染、授权反例与汇总核对。

| 类别 | 位置与内容 |
|---|---|
| 模块与契约 | `services/ota/go.mod`、`go.work`；`api/proto/iot/ota/v1`；`configs/ota.yaml` |
| 入口 | `services/apigw/server/backends.go`、`services/apigw/conf/conf.go`、`configs/apigw.yaml` 增加 `ota` 后端，不可回放的方法集合增加两个签发地址的方法。apigw 启动时要求配置的后端集合与镜像内登记完全相同，因此 `backends.ota` 必须与 apigw 镜像在同一步加入或移除，由 Chart 的 `apigw.excludeBackends` 控制，见[部署与运维](p4-operations.md)第 5.1 节 |
| 身份 | `Makefile` 的 `COMPOSE_KEY_IDS` 增加 `otadev1` 与 `ota202601`，`DEMO_IMAGES` 增加 `ota`；iam、product、device、command 的 `principal_token.keys` 与 `internal.callers`；ota 登记 apigw、command、data 的公钥 |
| 权限目录 | 由 [IAM](p4-iam.md) 的 IA-01 汇总到第 9 版目录，本专题只提供 proto 声明与取值：`tenant_admin` 授予 `ota:package:*`、`ota:deviceModule:read`、`ota:signingKey:read`，`tenant_viewer` 只授予三个 `read` |
| NATS | `deploy/nats/nats-server.conf` 新增 `OTA_PERMISSIONS` 与独立口令 `IOT_NATS_OTA_PASSWORD`；durable 的五处登记见共享契约 §7.3；`services/data/internal/biz/dlq/registry_test.go` 去掉对 `ota` 的跳过 |
| Outbox 工具 | `apps/iotctl/internal/outboxops/config.go` 的服务名单 |
| 对象存储 | `deploy/seaweedfs/start.sh` 新增身份 `iot-ota`，动作为 `Read`、`Write`、`List`，范围 `iot-firmware/$tenant/ota/*`，`List` 只用于租户清理，以及恢复后核对没有对应行的对象；`iot-app` 移除 `iot-firmware` |
| PostgreSQL | `iot_ota` 与账号已在初始化清单中，增加 `ota_purge` |
| Compose | `docker-compose.yaml` 的 `ota-migrate`、`ota`；`.env.example` 与 `check-ports.sh` 的端口；`init-p3.sh` 同类脚本中生成 NATS 口令、S3 口令、分页与令牌密钥；`wait-data-consumers.sh`；`smoke.sh` 改用 `asset` 代表共用口令账号，并增加 ota 的 NATS 与 S3 正反例 |
| Helm | `_workloads.tpl` 的迁移清单与调用图（`ota` 调用 iam、product、device、command，`apigw`、`command`、`data-writer` 调用 `ota`）、`_helpers.tpl` 与 `_p3.tpl` 的对象存储名单、`network.yaml` 的 `pool`、`s3`、`services.yaml`、`_pod.tpl`、`values.yaml` 与 schema 的 `keyIDs`、`objectIdentities`、`workloadResources`；`test/helm` 的期望集合 |
| 观测 | Prometheus 抓取与规则、`slo/ota.yaml`、`slo/generate.sh` 的服务清单、看板、runbook、`docs/standards/observability.md` 的指标表 |

`OTA_PERMISSIONS` 只含：发布 `iot.evt.*.ota.>`、`iot.down.*`、`task.ota.verify`、`audit.ota.>`、各 durable 的 `dlq.ota.<durable>`；按分区逐个列出自有 durable 的创建、查询、拉取与确认；`KV_iot_leader` 中 `outbox.ota`、`report.ota`、`maintenance.ota`、`task-cleanup.ota` 与 `pkg/purge` 的键；core 订阅 `dom.iam.permission.changed`、`dom.iam.tenant.updated`、`dom.product.product.changed`。`MSG.GET` 只授予 `EVENTS_{p}`、`DOMAIN` 与 `TASKS`，`pkg/mq` 用它把超过投递次数的消息转入 DLQ。没有任何流的清除与删除权限，也不能发布 `iot.evt.*.req.>`。

### 18.2 上线顺序

按共享契约 §10 执行，本服务相关的步骤：

1. data-writer、data-api、rule 能识别新事件类型。device 增列并部署 `device-ota`。
2. 部署 ota，创建全部 durable。此时北向可以创建与上传升级包，不能升级设备。
3. command 打开前，processor 的 `features.device_requests` 打开，ota 开始收到版本上报。
4. **补齐存量版本**：设备只在上线时上报版本，开关打开之前已在线的设备没有模块行，准备升级得到 `VERSION_NOT_REPORTED`。需要立即升级时，在开关打开后对 connector 再做一次滚动重启，设备按协议 §11.8 退避重连并上报。单租户在线设备超过约 13 万台时分批重启，两批间隔到 `version` 突发额度恢复（第 12.1 节），否则超出的上报会被丢弃。不急时等设备自然重连。
5. command 和 ota 全部副本满足[Jobs 第 5.4 节](p4-jobs.md)的占用规则后打开 `features.jobs`，先用一个验证任务走通全程，再开放批量升级。

### 18.3 回滚

- 迁移只前滚。首个版本没有 N-1，之后按 expand / contract。
- 停止升级先关闭 `features.jobs`，在途升级继续到终态。关闭 `features.device_requests` 会让 ota 收不到版本上报，在途执行将按超时结束，因此只在 ota 自身造成故障时使用。
- 模块行、任务与升级包的语义变化须先保证旧版本能读取。若回退至不支持第 6.2 节占用规则的版本，应先终结任务，确认模块占用已释放。
- device 的 `firmware_version` 可以随时从 `ota_device_module` 重建：由 ota 的 `ota reconcile-device-version` 子命令对指定租户的默认模块重新发布 `OtaModuleRecord`，`revision` 加 1，每秒不超过 100 条，约 0.09 MiB/s。它与批量任务共用共享契约 §11 的 0.14 MiB/s 归档预算，因此在没有批量任务放行时执行，或先把 `jobs.platform_rate_per_minute` 调低到 1200。

## 19. SDK 与模拟器

**SDK**（`sdk/device-go`）：

| 接口 | 行为 |
|---|---|
| `SetModuleVersion(module, version string)` | 登记当前版本。每次上线后逐模块自动上报，在线时调用立即上报 |
| `HandleUpgrade(func(ctx, Upgrade) error)` | 收到通知后按（模块、版本、摘要）去重。同一升级进行中再次收到通知时更新 `jobId`、`url` 或 `fileId`，不重新开始，之后的进度以新的 `jobId` 上报。当前版本已等于目标版本时不调用处理函数，重新上报一次版本 |
| `QueryUpgrade(ctx, module) (*Upgrade, error)` | 没有待执行的升级时返回 nil |
| `DownloadUpgrade(ctx, *Upgrade, io.WriterAt, opts) error` | HTTPS 用 `Range` 续传，MQTT 最多 2 个在途分片。地址过期自动查询换新，429 按协议 §11.8 退避。结束时核对长度、摘要与平台签名 |
| `ReportUpgradeProgress(ctx, *Upgrade, step, desc)` | 自动带回该升级最近一次通知的 `jobId`，变化 5% 以上或间隔 10 秒才发送，负数与 100 立即发送 |
| `Config.OTAKeys map[string]ed25519.PublicKey` | 设备内置的平台公钥。默认要求 `SHA256` 与有效签名，`AllowUnsignedUpgrade` 须显式打开 |

SDK 不实现烧写与重启，由应用在处理函数中完成。验签使用设备自己的 `productKey`，不使用通知中的任何身份字段。

**模拟器**（`apps/simulator`）：场景文件的 `groups[].ota` 增加：

| 字段 | 含义 |
|---|---|
| `module`、`version` | 初始模块与版本 |
| `download` | `real` 实际下载并验签，`skip` 只核对通知字段，供大规模演练 |
| `duration` | `{min, max}`，从收到通知到重启的时长 |
| `faults.download_failed`、`verify_failed`、`burn_failed` | 上报 -2、-3、-4 的比例 |
| `faults.rollback` | 上报 100 后以旧版本重新上线 |
| `faults.silent` | 收到通知后不上报进度，保持在线 |
| `faults.lost` | 开始升级后断线且不再上线 |

各比例之和不超过 1，按场景种子固定分配到设备，分片与重跑得到相同结果。`verify ota` 子命令比对本地记录与北向的执行明细、`ota_log` 与 `firmware_version`，按[验收设计第 6.2 节](p4-acceptance.md)分别统计通知和非空 `firmware/get` 应答，按设备去重核对并集。暂停后另列两者的到达次数和收件设备，不能漏掉取消前已取得参数的设备。

## 20. 实施任务

| 编号 | 内容 | 依赖 | 验收 |
|---|---|---|---|
| OT-1 | proto：`iot.ota.v1` 全部服务、错误、审计；`OtaModuleRecord`；错误码中英文模板 | 契约任务的 `DeviceEvent` 扩展 | `make lint`、`buf breaking`、契约样例通过 |
| OT-2 | `protocol/ota`：签名输入、验签、参数上限；协议第 8 章修订 | — | 向量与 fuzz 通过，协议文本与向量一致 |
| OT-3 | `pkg/oss.PresignGetAt`、`pkg/ratelimit.Local.ReserveN` | — | 同一签名时间两次签发的地址相同且可下载，超过 168 小时报错；预约超时后额度归还 |
| OT-4 | 服务骨架：配置、迁移、账号、健康检查、审计、`ota_purge`。一起提交 NATS 授权块 `OTA_PERMISSIONS`（发布 subject 与选主键）与独立口令，ota 调用其他服务所用的 SERVICE 签名密钥，以及镜像与 outbox 工具名单的登记 | OT-1 | 迁移约束反例、RLS、生产密钥拒绝启动；全栈中 ota 就绪并取得选主租约 |
| OT-5 | 升级包：接口、上传、`verify` 任务、签名、对象清理、配额、`BatchGetTenantUsage`。一起提交对象存储身份 `iot-ota`、`ota-task-verify` 的登记、apigw 的 `ota` 后端，iam、product 对 ota 的登记，以及 ota 对 apigw、data 的登记（验签公钥与 `internal.callers`，下同） | OT-2～OT-4、QT-1、设备数据专题的 `pkg/oss` 摘要支持、配额客户端 | 第 5.2 节与第 7.1 节除产品清理外的全部迁移；1 GiB 核对中途杀进程后完成；用量等于未删除且未核对失败的升级包字节之和 |
| OT-6 | 模块行状态机、`ota-report`、`firmware/get`、`ListOtaDeviceModules`。一起提交 `ota-report` 的登记与 device 对 ota 的登记 | OT-4、processor 的 `req.*` | 第 5.6、5.7、6.3 节逐行用例，乱序与重投 |
| OT-7 | `GetUpgradePackage`、`PrepareUpgrades`、`ota_job`、任务结束与验证判定、释放。一起提交 `ota-dom-command` 与 ota 对 command 的登记 | OT-5、OT-6、Jobs | 第 6.2 节逐行用例，并发只有一个 `READY`；回滚任务遇到其他任务的占用时不判为成功 |
| OT-8 | 回报循环，使用 JB-7 登记的 ota 到 command 的调用 | OT-6、command 的 `ReportJobExecutions` | command 停止 10 分钟后恢复，结果全部送达且不重复计数 |
| OT-9 | `ota-firmware` 及其登记、令牌、缓存、限速 | OT-3、OT-5、设备数据专题的 `protocol/chunk` 与 `pkg/oss.GetRange` | 第 6.7 节用例，G6 |
| OT-10 | device：三列、索引、`device-ota` 及其登记、DSL、`Device.firmware_version` | OT-1 | G7，EXPLAIN 走索引，规则范围引用被拒 |
| OT-11 | 清理参与：第 6.11 节的三级清理与 `ota-dom-purge` 的登记，含第 7.1 节的产品清理迁移 | OT-5、`pkg/purge` | 设备、产品、租户三级清理后残留为 0；产品清理在软删除之后、删除行之前终止并重做，用量只退还一次 |
| OT-12 | SDK 接口 | OT-2、设备数据专题的 `protocol/chunk` | 单元与互通测试，签名错误拒绝写入；升级中途收到同一升级的新 `jobId` 后，失败上报带新的 `jobId` |
| OT-13 | 模拟器 OTA 行为与 `verify ota` | OT-12 | 六种故障按种子可复现。E15 中只查询、只收通知、两者都收到的设备各计一次 |
| OT-14 | Helm 渲染、`iot-app` 移除 `iot-firmware`、烟测的 NATS 与 S3 反例，并汇总核对 OT-4～OT-11 提交的登记（第 18.1 节） | OT-4～OT-11 | Helm 渲染测试通过，每项授权至少一个被拒绝的反例，`iot-app` 访问 `iot-firmware` 被拒绝 |
| OT-15 | 指标、规则、SLO、看板、runbook | OT-5～OT-9 | 每条告警有触发测试与 runbook |
| OT-16 | 集成故障测试、e2e、性能与 CDN 验证，规范修订：messaging-nats 登记第 10.2 节各消费者的投递参数，api-design 的 API-80 登记 `PrepareUpgrades`、`ReportJobExecutions` 不带 `request_id` 的例外（[ADR-0062](../adr/0062-ota-ownership-and-signing.md)），security 的 SEC-32 写明 `MD5` 包没有平台签名、SEC-63 写明由解包方校验，database-postgresql 的 PG-28 清单，observability 指标表 | 全部 | 第 17 节全部用例有执行记录 |

## 21. 开放问题

| 编号 | 问题 | 负责人 | 结论 |
|---|---|---|---|
| Q1 | 平台签名的内容会改变已公开的协议第 8 章，即共享契约 §13 的 Q1 | 仓库所有者 | 已定：签名绑定升级包的完整标识，见第 5.3、5.4 节与协议 §8.2 |
| Q2 | 分片流量对指令时延的影响与真实 CDN 行为未实测 | ota 与接入维护者 | 随 OT-16 验证。不达标时先降低 `firmware.bytes_per_second` |
| Q3 | 1 GiB、16 MiB、1000 个升级包、分片速率没有真实业务数据支撑 | 产品与运维 | 上线后按用量调整，前两项是常量，修改需要发布 |

## 22. 评审记录

| 日期 | 评审人 | 结论 | 备注 |
|---|---|---|---|
| 2026-12-28 | 仓库所有者授权设计者确定 | 通过 | 见 [0269](../0269-p4-design-decisions.md) |

## 附录 A 移交项的归宿

| 来源 | 事项 | 归宿 |
|---|---|---|
| device D-N-6 | `firmware_version`、`fw_version_key`、索引与 DSL | 第 6.10 节，OT-10。改为 ota 发布事件、device 自己写入 |
| device D-N-5（ota 部分） | 删除清理与回执 | 第 6.11 节，OT-11 |
| device D-N-9（分片部分） | MQTT 分片下载授权文件 | 升级包见第 6.7 节，其他文件见[设备数据与文件](p4-device-ops.md) |
| device D-N-25 | 持续型任务 10 秒内纳入设备 | [Jobs](p4-jobs.md)。ota 侧对重复与动态放行的裁决见第 6.2 节 |
| device T6、§6.11 | ota 登记为 `ResolveDeviceTargets` 调用方 | 第 9.1、18.1 节 |
| command C-N-1（OTA 部分） | OTA 接入通用 Jobs | 第 6.1、6.2、9.2 节，OT-7、OT-8 |
| processor PR-N-3、数据面 §3.2、§7.1 | OTA Topic 分派，取代 501 | 共享契约 §3.3，第 10.2 节 |
| data §3 | OTA 流水 | 第 8.6、10.1 节，表与查询见[数据面增量](p4-dataplane.md) |
| 协议 §14.6 | OTA 与分片的事件类型 | 共享契约 §3.3，协议修订随 OT-2 |
| device-sdk S-N-2（OTA 部分） | SDK 接口与模拟器场景 | 第 19 节，OT-12、OT-13 |
| ADR-0036 | 复用 `pkg/lro` | 第 5.2 节 |
| ADR-0021 约定 10 | LwM2M 对象 5 大负载 | 不在 P4，见第 3 节 |
| 总体设计 §6 ota | 升级包、验证、批量升级、下载、扩展场景 | 第 5、6 节，批量策略见[Jobs](p4-jobs.md) |
