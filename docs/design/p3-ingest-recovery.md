# P3 接入证据恢复操作手册

`data ingest-recovery` 是一次性离线维护命令。用于[上行处理](p3-ingest.md)及[严格覆盖](p3-data.md)的接入证据恢复。常驻服务没有批准恢复的权限。恢复订单不撤销已发出的指令、通知或业务动作。

## 1. 先选处置方式

| 现场 | 动作 | 放行条件 |
|---|---|---|
| UPLINK、SCRIPT_RETRY 或 EVENTS 缺一个位置，原消息可按原决定重放 | `repair` | 每次只补一个有完整证据的原位，此后还须形成正常的连续检查点 |
| 计划内主库提升，旧主库尚可停写取证 | `timeline` | 换主前签署，换主后验证回放位置、时间线、每项处理证据及总线身份 |
| 实际丢失、原始证据不足、已冻结或无法核实原主提交 | `seal` | 永久封存。原代继续阻断，禁止对未证项补位 |
| 已完成封存，已备好全新的静止处理链 | `activate` | 全部租户登记永久 GAP、归档旧前缀并复核新基线后，重新执行正常启动核验 |
| 已登记且冻结的物模型路径须从新边界开始 | `model` | 重新核准当前版本、语义与修订，独立重建该路径的解释边界 |

### 1.1 先封入口并记录现场

1. 按[升级与恢复手册](../ops/p3-upgrade.md)撤回内外部放行，停止自动扩缩和新任务。冻结租户、设备范围、产品、脚本及状态变更。保全主库备份、时间线、总线和存储侧记录。记录事故号、UTC 时间、设备时钟偏差和受影响区间。保护原始资料，只向工单附脱敏索引。
2. 要修复的原始消息须先在原代走受控重放与正常处理。随后封闭全部发送端和重放入口，排空在途及待发，停下 processor、各个 writer、回填、data-api、状态生产与计划维护。确认每个 durable 的待投、待确认、等待拉取为零，主库旧租约已经释放或真实过期。未决关闭与清理意图按[保护记录核验流程](p3-ingest.md)先行处理。
3. 核对各个租户都已进入 `tenant_storage` 的路由清单。冻结路由写入，核对所有 PG 迁移已用同一版本完成。主库须可写，表所有者启用 RLS，禁止超级用户和 BYPASSRLS。核实主机和服务器对时，检查备份的可恢复性。只有永久封存允许在旧总线不可达时执行，此时须在外部隔离原写者和旧集群。
4. 禁止人工修改 `contiguous_seq`、位图、检查点和 guard。禁止清库、删除旧流、重建同名消费者或用初始化重试绕开来源校验。签署前或执行中若现场改变，保持停写，按实际故障重新核验。

### 1.2 配置与身份分离

复制[独立配置示例](../../configs/data-recovery.yaml)到受控作业的只读挂载。示例默认没有审批人，无法运行。运维人员负责部署配置和签发短期凭据，执行者无权自行替换审批人名单、数据库目标、基线文件和作业镜像。

- `migrate.dsn` 指向 `iot_data` 当前主库的迁移账号，通过 `IOT_DATA_MIGRATE__PASSWORD_FILE` 挂载短期凭据。处理业务表时逐租户开启事务，始终校验 `tenant_id`。
- `recovery.approvers` 是两个或更多不同人员的登记表。键为人员的规范 UUIDv7，值为其 Ed25519 原始公钥的标准 Base64 编码。公钥为 32 字节，不能使用 PEM 文本或复用同一公钥。两名审批人独立保管私钥，离线作业禁止挂载私钥。执行者和审批人职责分离。
- `recovery.baseline_path` 是原封不动的 `baseline.json`。核对 `script_pools`、`replicas` 和 `nats.partitions` 与其来源一致。生产副本数为 3。只有 `activate` 使用新代清单。永久封存不访问 NATS。
- 本地只读用户为 `ingest-recovery`，用 `IOT_DATA_RECOVERY__NATS__PASSWORD_FILE` 指向临时挂载。Compose 宿主上的专用文件为 `deploy/compose/data/secrets/p3/nats_ingest_recovery_password`。采用 operator/JWT 的环境用独立短期 `recovery.nats.creds_path`，不得混用口令、NKey 或 token。
- 只读身份仅允许账户 INFO，U、R、E、INGEST_RECEIPTS、PROC_PLAN 和 PROC_GUARD 的 STREAM.INFO，四类来源所需的 CONSUMER.INFO，PROC_GUARD 的 MSG.GET 及回复收件箱。只查实际分区、脚本池以及已登记的 processor 与 data 订阅。禁止读计划正文、发布、清理或改写任何来源。短期凭据不挂到常驻容器。

## 2. 生成清单、双人审批与执行

以下示例中，`CFG` 是对应动作的受控配置，`EPOCH` 始终是变更前正在使用或已封存的旧来源代。为每次审批指定新的 `MANIFEST`、`APPROVALS` 私有文件名。所有命令须检查退出状态。守护程序日志与标准输出分开保留。

```bash
set -euo pipefail
umask 077
data --config "$CFG" ingest-recovery inspect --action "$ACTION" --epoch "$EPOCH" > "$MANIFEST"
sha256sum "$MANIFEST"
```

上例适用于 `timeline`、`seal` 和 `activate`。`repair` 和 `model` 的检查参数见后文。`inspect` 只取证，输出未经格式化的 JSON 原文。每单有效 15 分钟。留存清单、审批单、两位审批人当时生效的公钥版本、发布工单及签名文件。禁止对原文字节重新排版、添加换行或从终端复制后签署。

两名审批人分别核对同一 SHA-256 摘要和具体目标，包括来源代、物理流、WAL、保护记录、主库状态、动作影响、截止时间以及新代起点。核实所有人都理解永久损失的范围。各自在独立签名终端签署收到的同一份原文。以下为受控签名端已有 Ed25519 密钥时的例子。

```bash
openssl pkeyutl -sign -rawin -inkey "$SIGNING_KEY" -in "$MANIFEST" -out "$SIGNATURE"
openssl base64 -A -in "$SIGNATURE"
```

审批系统将结果放入一个 JSON 数组，每项只有 `operator` 和 `signature`。示意中的占位符必须换成实际登记的 UUID 与独立产生的标准 Base64 签名。作业没有签名功能。

```json
[
  {"operator": "<第一名审批人 UUIDv7>", "signature": "<第一份签名>"},
  {"operator": "<第二名审批人 UUIDv7>", "signature": "<第二份签名>"}
]
```

```bash
data --config "$CFG" ingest-recovery apply --manifest "$MANIFEST" --approvals "$APPROVALS"
```

`apply` 不接受动作、流、位置等覆盖参数。执行时重新获取实时证据。读取总线时不持有 PG 事务锁。受控写事务拒绝未到期的租约、同一时刻的维护以及清单之外的证据变化。成功提交的同一订单在有效期内原样重试没有新的效果。超时不代表数据库已回滚，先核对第 5 节的审计状态。

## 3. 原位补证和主库换主

### 3.1 逐个原始位置补证

1. 核实原死信仍在且允许重放。用现有受审计的 DLQ 重放操作让生产处理链重新处理原始字节。只有原 `processor-uplink`、实际 `processor-script-<pool>` 或 `data-writer-tdengine` 的来源可用。其他消费者对同一事件的重放无法生成这项凭据。
2. `data-api` 校验来源代、真实流及实序号、mid、原始头与正文、重放声明和首判引用。重放发布必须得到非重复 PubAck。原消息与新位置的对应关系进入强制 RLS 的 `data_replay_witness`，只存身份与摘要。发布结果不明、只有重复确认或对应关系未入库时，不得推测目标。
3. 让新位置依正常流程处理。U 和 R 须由已校验的处理凭证置位。需计划的项还要验证原入口决定仍开放、原头存在且来源与 guard 一致。E 必须复用首次规范化后的消息原文和已存在的资格位，由原写入链确认，且原位置仍有相符的未决写入或缺失事故。新位置被确认后，原位置仍然是 0。
4. 按第 1 节停写，逐项执行下列检查。输入的是原物理序号，不能填 DLQ 位置或新位置。

```bash
data --config "$CFG" ingest-recovery inspect --action repair --epoch "$EPOCH" \
  --tenant "$TENANT" --stream "$STREAM" --sequence "$ORIGINAL_SEQ" > "$MANIFEST"
```

按第 2 节签署并执行。受控作业只在真实位图中确认已证的新位置和未证的原位置后，将这个原位交给常规 OR 与连续折叠逻辑。下游产出上界已经随新位置提交，不重新推导。E 仍等待新的连续检查点、覆盖核销及必要的重算。其他缺位不能一起跳过。证据无法补齐时执行第 4 节。

### 3.2 可完整取证的时间线切换

1. 在旧主库仍可访问、旧时间线与登记一致时，完成全链停写。令 `ACTION=timeline`，按第 2 节检查并签署。记录旧主库 WAL 上界，保护旧库直至确认所有旧写者退出。
2. 按受控主从切换流程确认复制回放完整，再提升备库并隔离旧主。调整离线配置的数据库目标，其余审批条件保持原样。在新主库执行同一订单。系统要求新时间线更高，`pg_last_wal_replay_lsn()` 不低于原主已签 WAL 位置，旧库和新库接入证据摘要一致。新主自行写出的 WAL 不能替代已回放位置。
3. 作业仅更新受控的主库时间线及启动栅栏，不修改任何已证位、保护记录或业务结果。缺少旧主订单、复制情况不明、证明摘要不一致、总线身份变化或审批过期时，不能在已提升的新主库重新签出旧主证明。维持隔离并转入第 4 节。

## 4. 无法核实的旧代与新边界

### 4.1 永久封存

按第 1 节保全证据并封闭入口，以 `ACTION=seal` 取得独立审批单并执行。该操作不可撤销。作业归档原分区健康快照，排除旧版租户游标，冻结旧代进度和清理，标记全局损失。未完成的检查点进入 `gap`，已完成的检查点只按原代保留。旧位图、产出上界、保护记录、计划退役意图和事故不得改成成功。完成此步骤后保持停写。

### 4.2 建立新的静止边界

1. 将原账户和旧流留作隔离证据。按[来源与证明分离](../ops/p3-upgrade.md#41-来源与证明分离)准备新的受控来源、独立的写入证明代和全新的空处理链，预建流及 durable。新代使用新的 UUIDv7，禁止复用已封存代号。在受控环境单独核对其他业务流和未完成任务归属。
2. 旧代封存后保持停写，确保新基线的可信切点严格晚于封存时刻加 302 秒。这覆盖旧输入允许的 300 秒未来点和 2 秒时钟偏差。通过受控 iotctl 初始化新环境并读取真实 `baseline.json`。新 U、R、E、处理凭证和计划流使用真实空起点，guard 必须与初始化清单逐项相同。禁止把存量非零尾直接签成新代的成功前缀。
3. 将离线配置指向新基线及其只读总线，PG 仍指向封存记录所在的主库。以 `ACTION=activate`、原 `EPOCH` 生成第二份独立审批单。确认新代与切点后按第 2 节执行。
4. 首次准备将封存代绑定到唯一的新代与清单摘要。按路由顺序逐租户归档旧 `status_prefix` 和 `data_prefix_checkpoint`，推进原始、镜像与状态的 `source_from`、`complete_from`、`loss_through` 和修订。旧未决缺口转为 `lost`，另登记旧代覆盖范围的永久 GAP。状态损失保存新修订。原有模型冻结和语义约束继续有效。
5. 每个租户的归档与处理进度同事务提交。最后重新核对来源现场、路由集合和已完成数量，全部满足后再登记新代。中断时旧代仍冻结。清单未过期且现场未变化，可用原文件和签名继续。过期后重新检查并签署同一目标，不能另选新代或手写游标。若已绑定的新环境不可证明，请持续隔离，保全原现场并升级为存储恢复事故。
6. 新代登记后保持外部入口关闭。按[静止连接基线](../ops/p3-upgrade.md#52-恢复可信窗口并验证)逐租户重新建立完整状态前缀。旧代快照只供审计。核实新代所有副本和消费身份后按第 5 节恢复，不得将新前缀用于旧代窗口。

### 4.3 不兼容物模型重新核准

1. 限制 product 发布、停止新的上报和重放。按原流程排空全部上行、脚本、EVENTS、处理凭证与回填，在 schema 登记完当前版本和冻结路径后停止 processor、writer、回填及持有目录缓存的 data 服务。确认全部进度已连续至真实流尾，没有未决损失；单独封存旧代或批准换代都不会解除路径冻结。
2. 只给本次离线作业配置 `product.target`、`product.timeout`、`principal_token` 与单独授权的 `service_token`。由 data 服务身份查询 product 的当前存储版本和该版本不可变文档，沿用常规 data 服务的密钥注入方式。这些服务签名凭据与离线审批公私钥分开管理。其他恢复动作不加载上述参数。
3. 用 `data ingest-recovery inspect --action model --epoch "$EPOCH" --tenant "$TENANT" --product "$PRODUCT" --path "$PROPERTY_PATH"` 取得清单。路径为原标识，如 `Temperature`、`meter:Voltage.phaseA`，区分大小写。确认未废弃、实际冻结、路径与产品登记均为当前版本。双人核对原语义摘要、当前单位和类型、新摘要及各来源修订后，独立签署清单原文。每次只核准一个路径，数值路径包含普通列和资格镜像。
4. 整个现场保持停写。以清单 issued_at 为准，**严格超过 302 秒且早于 15 分钟过期时间**时执行 `data ingest-recovery apply --manifest "$MANIFEST" --approvals "$APPROVALS"`。该等待覆盖旧输入允许的 300 秒未来采样与 2 秒时钟偏差。签名、目录、主库状态、真实流尾或守卫任一变化均不得沿用旧清单。按审计记录核实执行结果。
5. 同事务设置新语义摘要、单位、类型、比例 1、`compatible_since` 和毫秒向上对齐的 `model_from`，推进修订，历史损失界限保留。原版本与无版本旧消息不能重写新语义。重新发布依赖旧语义的规则或策略，按切换方案使用新的 latest 证明代、重启所有持有旧目录的进程，核验新检查点和冷填充，复验跨界窗口拒绝和新界内结果，再放开准入。旧区间不按新单位解释。

## 5. 审计、验证和重新放行

`ingest_recovery_audit` 是平台级双人审计账。按受控只读会话核对审批单 ID、两名审批人、完整清单摘要、代次、时间线与完成时刻。以下为只读查询，`request_id` 取审批原文的 `id`。

```sql
SELECT id, action, source_epoch, next_epoch, operator_one, operator_two,
       encode(manifest_digest, 'hex') AS manifest_sha256,
       old_timeline, new_timeline, wal_floor, effective_at, finished_at
FROM ingest_recovery_audit
WHERE id = :'request_id'::uuid;
```

- `activate` 有准备阶段。若 `finished_at` 为空，核对 `ingest_retired_epoch.archive_count`、目标摘要和已完成的租户归档，禁止放开入口。作业在本地事务中同写审计 outbox。恢复普通进程后核对 `ingest_recovery` 的 `reserved` 和 `completed` 审计事件。其他动作只有完成事件。
- 完成事件只证明受控变更已提交。启动原定处理链，核对新租约、全分区实时拓扑、U/R/E 实际连续前缀、事件输出上界、guard、最新检查点与健康观测。逐租户检查范围损失、模型和连接前缀修订。待原事故确证后按正常核销流程处理重算，历史永久 GAP 仍然有效。
- 新环境的 `EVENTS_{p}`、`DOMAIN` 和 `TIMERS` 都是新建的流，规则服务会封存旧进度。放开入口之前，按[处置手册](../ops/runbooks/rule/iot-rule-source-sealed.md)恢复。
- 核实依赖服务健康、静止基线、冷填充和审计投递。先用一个获准的合成样本确认原始、镜像、资格和拒绝范围，再按[升级手册](../ops/p3-upgrade.md)单独审批放行。撤销离线凭据并归档审批材料。任一项无法验证时维持隔离，禁止把永久损失当成空结果。
