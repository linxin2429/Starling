# P3 首装、升级与恢复操作手册

适用范围是 P2 存量环境切换、P3 常规升级和隔离恢复。发布负责人负责入口和批次，数据负责人与消息总线值班共同签认来源及进度，安全负责人核准出站、撤权和恢复身份。操作前阅读[部署设计](../design/p3-operations.md)、[应用 Chart](../../deploy/helm/starling/README.md)、[监控交付](../../deploy/observability/README.md)和[阶段验收口径](../design/p3-acceptance.md)。

**立即停止放量的条件包括越权连接、错收、重复效果、来源或授权代次倒退、隔离与证据链无法证明。** 先限制受影响的新输入和派发，保留结果接收、核销、审计和兼容消费者。禁止删除流或 durable、清空水位、回滚数据库结构、改写已选计划或重放已成功分支。跨服务丢失风险直接升级。疑似安全事件立即通知安全负责人和仓库所有者。

## 1. 变更前检查

建立一份受控发布记录，使用 UTC。记录环境、命名空间、release、负责人、审批号、镜像摘要、旧版本和新版本配置修订、回退摘要、迁移历史、证书与密钥版本、时钟偏差、允许停顿和最近一次备份恢复抽查。只留脱敏的证据索引及计数，不收集密钥、消息正文、连接串、地址或个人资料。

| 检查点 | 通过依据 | 不通过时 |
|---|---|---|
| 版本与兼容性 | 对应候选提交的 CI、Helm 渲染、隔离功能验收和 P2 回归通过。旧应用可读扩展后的数据库，兼容进程可消费已接管事件。已核对 IAM 存量通配授权及 APP 权限 | 阻止变更。必要时拆分发布，保留原链路 |
| 存储与恢复 | PG 基线和 WAL 时间线、TDengine 备份、流身份、S3 版本及 KEK 有独立恢复能力。已记录各存储最后可证明的提交点 | 补齐备份并在隔离地点抽查后再切换 |
| 资源与采集 | 对照[容量设计](../design/p3-operations.md#5-容量和可靠性)逐节点核实有效磁盘、每流 MaxBytes 和 MaxAge、当前首尾、最老消息、在途写量和副本追赶。监控独立于业务通知链 | 按最短可用时间和余量控制维护窗口。扩容后复核，禁止缩小在用上限 |
| 身份边界 | 业务、平台、迁移、DEK、写入维护和分组身份彼此分离。准备新旧公钥重叠期和撤权清单。公网默认拒绝 | 保持出口和新规则关闭，逐个修正拒绝与授权正例 |

生产命令假定在已审核的运维环境中执行。先核验 `kubectl`、`helm` 和 `nats` 所用上下文。下文 `$config` 是 iotctl 的目标配置，`$old_config` 是旧配置，`$values` 是不含密钥的发布值文件，`$ns`、`$readns`、`$writens` 是应用、专用读端和写端命名空间，`$release` 是应用发布名。不要复制生产凭据到开发仓库。

## 2. 全新本地环境

只在确认项目名、端口、密钥目录与数据卷独立的开发环境执行以下步骤。已有卷先执行第 3 节的存量切换检查。初始化脚本会写入本地密钥和配置，不能用删除旧卷验证可升级性。

```bash
make env
make up
make ps
make seed
make partitions
make smoke
make verify-obs
scripts/verify-observability-p3.sh --capture
```

检查 `nats-init`、S3 初始化、各库迁移和消费者就绪作业的退出码。确认 `p3-consumers-ready` 与原数据面检查都通过，必要时看 `make logs S="p3-consumers-ready nats-init"`。开发种子使用预留的 `p3subscriber` 测试租户。对照 `IOT_P3_DELIVERY_TENANTS` 核实真实归属，拒绝复用来源不明的旧身份。生产必须替换为 IAM 的实际租户清单。观测采集会临时开启 processor DEBUG 并写入冷柜测试数据。已有证据时改用[只读复验](../../deploy/observability/README.md#验证)。

## 3. P2 存量切换

首次建立可信基线需要停写。P3 常规升级沿用已核准的来源代、基线和证明代，跳过重建，直接核查第 4 节的清单与部署条件。

存量升级先把内部和外部两份放行清单都显式置空，确认所有副本已生效。Compose 对应 `IOT_P3_ROLLOUT_INTERNAL` 和 `IOT_P3_ROLLOUT_EXTERNAL`，示例文件中的通配内部和预留 WSS 测试租户只适用于全新开发环境。Helm 使用 `rollout.internal`、`rollout.external` 两个数组。预发布和生产只允许标准小写 UUIDv7，禁止通配。外部清单必须是内部清单的子集。

1. 以原配置运行 `iotctl --config "$old_config" nats status` 和 `nats stream report`。记录每个流及 durable 的创建时间、过滤、消息首尾、确认水位、未投、未确认、活动拉取数与副本。比较目标清单，仅允许已批准的增量和扩容。原分区数和存储类型保持不变。
2. 冻结影响授权、租户、产品、脚本、范围和设备的写入，关闭规则发布、订阅入口和外发。停止新增设备上行、状态生产、新指令和重放任务，保持原消费能力。排空 UPLINK、SCRIPT_RETRY、全部在途 EVENTS、待发事务和防抖待办，核对状态处理、指令和即将到期的定时义务。为未能结束的工作保留明确归属与兼容处理能力。
3. 暂停旧控制器、自动扩缩、后台回填和拉取。逐分区确认待投、未确认、等待拉取均为零，流无未核实损失，最后提交位置稳定。旧 writer、processor、离线工具与脚本均退出。撤销旧写权限，逐节点断开 Valkey 已认证的旧连接并验证旧身份无法重连。停用账号本身不会驱逐已有连接。旧实例未退场就不能开始新证明。旧 command 和 scheduler 退出时会各自在 `mq_outbox` 写入收尾审计 `audit.command.platform_task.finished`、`audit.scheduler.shard.released`，由新版启动后补发。关停后仅允许剩下这两类晚于关停时刻的记录，登记其 ID，新版就绪后逐条确认 `published_at` 已有值。出现其他主题或更早的待发记录时视为没有排空，停止切换。
4. 检查旧环境是否只在空库初始化时建库。补齐 rule、alarm、notify 库、受限登录、RLS、对象前缀和最小权限，按现有[环境流程](local-environment.md)和目标版本部署清单处理。数据库只允许 expand。按服务核对已提交 DDL、goose 版本、并发索引和锁等待后再重试。回填按审计任务分批推进，每次最多 5000 行，保留水位。
5. 全部处理链静止后，按第 4 节初始化来源。将 `data-writer-tdengine` 原 durable 的属性、事件、状态三个精确过滤原位扩展为 `iot.evt.*.>`。核对创建时间和确认水位不变。旧消费者过滤不符、仍有拉取或来源在变化时停止，禁止删除重建。

## 4. 来源、流和部署

### 4.1 来源与证明分离

| 受控文件 | 首次创建和分发 | 升级与丢失处理 |
|---|---|---|
| `source_epoch` | 部署生成的 UUIDv7，绑定流身份、分区拓扑、处理链和启用水位。用于 iotctl 的 `p3.source_epoch`、processor 和 data-writer | 正常升级沿用。流代、计划、回执或真实位序不可核实时暂停计算和清理，关闭旧代并登记缺口 |
| `baseline.json` | `p3.baseline_path` 指向持久的独立目录。初始化自动核对原点、guard 和各分区实际序号。空流基线为零，存量从封流尾开始 | 归档原始文件与创建时刻。保留失败时的 `.pending`，用相同清单且来源不动才能继续。丢失时从可信备份恢复，禁止手工补位 |
| `proof_epoch` | 独立的第二个 UUIDv7，同一代全部 data-writer 与 rule-eval 共享 `latest.proof_epoch` | 更换不兼容写入方或从不可信备份恢复后换代。不能用最新值的普通冷填标记替代资格证明 |

核对 `p3.block_size` 和 Helm 的 `ingest.blockSize` 相同，逐分区计算一整块能否在停止线前写完。目标设置须与实际容量相符，禁止照搬单节点默认预算。脚本重试池包含真实在用和排空中的产品池，排除规则专用 r0。每个 processor 使用独立验证槽与对应账号，同一来源代内重启沿用原槽。

只有受控 iotctl 运维身份可以初始化或扩容。空环境无实际租户时使用空 `p3.sink_groups`，同时在应用值文件将 `sink.groups.default` 和 `keyIDs.rule-sink-default` 置为 `null`。建立 IAM 租户后再按 `组名=租户UUID,租户UUID` 填写，多组以分号分隔，租户只能归属一组。补齐组账号、受限 PG、NATS、签发身份、路由和网络策略后再预建流，禁止临时开放全部目标。

Helm 默认启用遥测日志。建流前按[遥测手册](telemetry-log.md)核对授权与容量，并在管理配置 `$config` 设置 `telemetry.enabled=true`，与 Chart 的 `telemetryLog.enabled` 保持一致。已有环境分步启用时，建流后先按手册固定关闭状态。

```bash
set -euo pipefail
iotctl --config "$config" nats init --replicas 3
iotctl --config "$config" nats status --replicas 3
nats stream report
```

预发布和生产核对三副本、leader、跟随者追赶及账号 IOT。局部初始化失败时先核对实际差异，再按同一已批准清单重跑。已经激活的环境必须先通过只读 `nats status` 核实原清单。怀疑历史或消息丢失时禁止以 `init` 尝试修复。归档激活清单、来源代和证明代，创建只读 `<release>-ingest` ConfigMap，三个键使用上表文件名。按[挂载约定](../../deploy/helm/starling/README.md#22-上行来源写入证明和维护账号)复核每个单元可见范围。

### 4.2 先配置访问层再部署应用

在受控集群先交付[观测规则与面板](../../deploy/observability/README.md)。核对账号、专用适配器和十个迁移入口。预安装钩子所需 Secret 与网络路径均须已就绪。

```bash
set -euo pipefail
chart=deploy/helm/starling
helm upgrade --install "${release}-reader" "$chart" -n "$readns" -f "$values" \
  --set-string readerAccessFor="$release" --set-string readerClientNamespace="$ns" --wait
helm upgrade --install "${release}-writer" "$chart" -n "$writens" -f "$values" \
  --set-string writerAccessFor="$release" --set-string writerClientNamespace="$ns" --wait
helm upgrade --install "${release}-access" "$chart" -n "$ns" -f "$values" \
  --set-string migrationAccessFor="$release" --wait
for svc in iam product device pki scheduler command data rule alarm notify; do
  kubectl -n "$ns" wait --for=condition=Ready --timeout=180s "externalsecret/${release}-$svc-migrate"
done
helm template "$release" "$chart" -n "$ns" -f "$values" --show-only templates/migrate.yaml
```

核对每个迁移 Job 的凭据、网络策略、配置修订与镜像。按服务写入方的镜像执行，重点确认 data-writer、rule-eval、notify-api。空库先按应用手册完成受控迁移与管理员、PKI 引导，再撤销临时授权。

**仅空环境第一次安装**使用引导模式。安装后确认 16 个调度分片各有一个持有者，data-writer 固定表及镜像结构符合预期，已有数据面消费者与 `data-rule-exec` 就绪。引导阶段的巡检消息由 TIMERS 暂存。

```bash
helm install "$release" "$chart" -n "$ns" -f "$values" --set writerBootstrap=true --wait --timeout 25m
```

进入完整部署。已有环境禁止升级或回退到引导模式。通过分阶段值文件和镜像摘要先更新 IAM、范围来源、scheduler 等提供方，确认旧写入方已退场、撤权广播和许可缓存已更新，再按依赖顺序更新调用方。首次可信切换先让新版 writer 确认 schema、原 durable 和真实处置前缀，再启用新版 processor、data-api 和 rule-eval。跨版本不兼容的单元在维护窗口中分步启用。保持客户入口与出站关闭。

```bash
helm upgrade "$release" "$chart" -n "$ns" -f "$values" --set writerBootstrap=false --wait --timeout 25m
kubectl -n "$ns" get pod,job,cronjob -l "app.kubernetes.io/instance=$release"
```

启用遥测日志时，确认所有副本都已更新，再由管理任务执行 `iotctl --config "$config" nats telemetry bootstrap --execute`，用 `iotctl --config "$config" nats telemetry status` 核对分区。已有开关选择会保留，分步启用按[遥测手册](telemetry-log.md)完成读者登记和切换。

如需补建组，先通过限制到管理员的入口取得 IAM 真实租户 ID，扩展组配置，再依次重做授权、建流、访问层和完整部署的检查。新旧许可不得重叠。部署成功仅表示编排完成，继续执行第 5 节。

## 5. 入口放行

### 5.1 核对持久订阅和就绪证据

使用只读身份按[启动清单](../design/p3-operations.md#63-入口放行检查)核对真实分区与全部组。检查流名、账号、创建时间、leader、过滤、确认方式、投递起点、MaxAckPending、待投、未确认和实际拉取进程。Interest 在消费者建立前移除的事件无法凭空补回。

| 流 | 逐项检查 |
|---|---|
| 每个 UPLINK、EVENTS 和计划分区 | `processor-uplink`。EVENTS 上的 `data-writer-tdengine`、`data-writer-latest`、`data-writer-cmdlog`、`device-status`、`rule-eval`。核对同分区 `PROC_PLAN_<p>` 和共享 `PROC_GUARD` 的代、块长与实际 guard 序号 |
| SCRIPT_RETRY、INGEST_RECEIPTS | 每个真实产品池的 `processor-script-<pool>` 覆盖普通和模拟两种转存。回执由 `data-ingest-receipt` 持久接管 |
| DOMAIN、TIMERS | DOMAIN 上的 `data-dom-tsl`、`rule-security`、`rule-alarm`、`rule-notify`、`alarm-notify`。TIMERS 上的 `rule-timer`、`alarm-timer`、`data-timer`、`notify-timer` |
| TASKS | `data-task-dlq-replay`、`data-task-export`、`alarm-task-export`、`rule-task-publish`、`rule-task-recompute` |
| RULE_EXEC、NOTIFY、SUB 和每个 SINK | 依次为 `data-rule-exec`、`notify-send`、`rule-sub-index` 和 `rule-sink-<组>` |

在 [P3 总览](http://127.0.0.1:3000/d/iot-p3) 按发布和工作负载核查版本、就绪、新增拒绝、审计、业务接管、积压和预算。分片查询应返回 16，任一分片不能同时出现两个持有者。对照 `iot_scheduler_clock_skew_seconds` 和 PG 时钟，偏差超过 1 秒排查时钟并暂停调度竞争。核实副本 `/healthz`、`/readyz` 和 gRPC Health。出站单元探针不应拨号厂商服务。

```promql
count(sum by (election) (iot_leader_is_leader{election=~"shard-[0-9]+[.]scheduler"}) == 1) or vector(0)
```

```promql
max by (stream_name, consumer_name) (stream_consumer:iot_mq_backlog_messages:max)
```

```promql
min by (stream) (iot_mq_stream_buffer_seconds{stream=~"EVENTS_[0-9]+|INGEST_RECEIPTS|RULE_EXEC|SINK_.+"})
```

缺样先检查发现、ServiceMonitor、网络、NATS exporter 和 leader。主动暂停只影响该流与 durable 的派生积压告警。缺采集、流或消费者失踪、容量耗尽和真实 DLQ 一律检查。时间与字节余量取更短的边界，不能据空间稳定推断 SUB 仍有历史。

### 5.2 恢复可信窗口并验证

1. 确认 IAM 管理写冻结期间已恢复租户、主体和授权三类代次，存量许可和旧签发者已退出。设备范围基线必须在旧写入方全部退出后建立。以静止时 writer 激活记录中的 `ingest_health.source_from` 向上取整到毫秒作为 K。data-api 先以固定条件遍历全部有效设备，每页再强读最多 1000 个明确 ID 和连接证据。中断时换批重做。核实各租户 `data_prefix_checkpoint` 的来源代、批号、切点、设备数和 `finished_at`，逐一对照采集和发布审计。缺项、跨范围、漏版本或中途写入都要重做。禁止以 K 伪造最后连接变化。
2. 检查上行位图和每个真实脚本池的已决位置，按 UPLINK → SCRIPT_RETRY → EVENTS 冻结边界并等待原检查点。每一级都须覆盖上一级已确认产出。验证合格、补传、模拟、迟到边界、未来点及同包混合资格，核实原始表、数值镜像和最新值证明。资格缺失、同毫秒相互冲突、过期回填、旧代以及无法核实的窗口按未知处理。确认检查点和各路由 `coverage_revision` 后放行整窗，不缩短窗口掩盖缺口。
3. 在隔离场地用受控租户执行[功能验收](p3-acceptance.md)。逐个原业务键核对决策、动作、告警变更、站内信、归档、订阅和撤权反例。区分提交、消息确认、接管、物理尝试和可查终态。重试、扇出与合并都会改变数量，禁止用上下游吞吐差认定丢件。
4. 对授权租户按累计集合放量，顺序为一个受控租户、10%、50%、100%，向上取整且跳过重复集合。每批至少 30 分钟并有有效样本和逐键核查。连续 5 分钟规则决策 P99 超过 500 ms、就绪首投 P99 超过 2 s 或原有业务退化时暂停新批。样本不足保持当前批次。未通过真实 CNI 验证和渠道授权验收的路径继续关闭。

基线核对由受控身份在单租户只读事务中执行。以下查询应在已设置 `app.tenant_id` 并核对租户的会话中运行。未出现检查点、静止期设备计数不符或缺少完成标记时保持停写。切换后创建的设备从各自创建时刻计算，单独核对。

```sql
SELECT source_epoch, batch_id, cut_at, device_count, finished_at, next_fold_at
FROM data_prefix_checkpoint
WHERE tenant_id = current_setting('app.tenant_id')::uuid
LIMIT 1;
```

rule-eval 只读最新值脚本需要 `EVAL_RO` 和 `TIME`。核对 Valkey 主节点、候选节点、writer 和 rule-eval 时钟。节点时差超过 2 秒，或证明中记录的写入时间晚于当前毫秒时，停用依赖该证明的判断。修复 NTP 并按批准的证明代切换流程重建后再恢复。禁止直接修改证明中的时间。

逐批同步 rule、alarm、notify、data 和 command 的有效配置。先核实内部准入涵盖受控告警、站内信、导出和定时降采样。再单独核准外部租户和具体目标，验证真实命令写出、外部通知与转发分别受限。用未放行租户作反例，核实权限、绑定、许可和配额仍生效。回退时先收缩外部再收缩内部清单，等待所有副本收敛。保留历史查询、停用、取消、接收回证、未知项查证和审计能力。

### 5.3 指定设备的连接前缀补建

适用同一接入来源代内初次基线已经完成，少量设备的旧段已越过保留期、已确认永久损失或漏采，无法再从完整历史重算的情况。可补写的缺口应先按原始消息和真实位置补齐，不能以新切点绕过未决缺口。跨代切换应先封存旧代，按第 5.2 节为新代重新建立完整基线。

1. 核对租户、设备、原切点、最后已证变化、可读区间、事故和审批单。按第 3 节封上行、状态生产和设备增删，排空消息、两端状态处理、待发和防抖待办，保留 writer 的检查点采样。确认本次冻结后没有新发布，所有未决状态缺口均已处理。
2. 在 data 主库只读事务中核对下列结果。选择**封流排空之后**的 `cut_at`，同时满足 15 分钟以内和同一已核准的来源代。若无结果，等待新的真实检查点。不能手工更新状态、尾序号、确认位置或变化时间。

   ```sql
   SELECT c.source_epoch, c.id, c.cut_at, c.settled_at
   FROM ingest_checkpoint c
   JOIN ingest_health h ON h.source_epoch = c.source_epoch AND h.source_partition = 0
   WHERE c.state = 'ready' AND c.settled_at IS NOT NULL
     AND c.cut_at BETWEEN now() - interval '15 minutes' AND now()
     AND NOT h.blocked AND NOT h.frozen
   ORDER BY c.cut_at DESC
   LIMIT 5;
   ```

3. 以受控工具身份在隔离的维护进程使用当前独立 data-api 的配置、受 RLS 限制的应用账号与服务身份。单批最多 100 台，明确填写全部 UUIDv7。命令先校验封流证明和版本，两次强读设备，排除并发写和活跃折叠，再复核全部上行、重试、事件分区的连续位置与尾序号。任何条件失败时整批回滚，查明变更后重新取得证据。

   ```bash
   data --config "$data_api_config" repair-prefix \
     --tenant "$tenant_id" --source-epoch "$source_epoch" \
     --checkpoint "$checkpoint_id" --device "$device_ids" --quiesced
   ```

4. 核对输出中 `repaired` 和 `preserved` 的总和等于目标设备数。已验证的设备仍保留旧边界，无写入的重复执行不再产生修复审计。按检查点 ID 查 `status_prefix.repaired` 系统审计和对应设备的真实前缀。确认同代同状态的首次生效时刻未被刷新，K 以前的遗失区间仍为未知。再次检查原来源、已证位置与实际设备清单无变化，再按第 5.2 节逐步解封。

### 5.4 第二版规则的准入与回退

1. 保持 `advanced_rules: false`，先升级全部 apigw、rule-eval 和执行后台作业的副本。旧网关可能丢弃未知 JSON 字段，旧程序缺少领取前的代次核对。滚动升级期间只写第一版，原规则无需迁移。
2. 核对所有消费副本版本与预算，统一配置 `advanced_rules: true` 或 `IOT_RULE_ADVANCED_RULES=true`。确认全部副本生效后再开放第二版写入口。先用无外发图验证草稿、预览、试跑和恢复，原有租户许可与派发开关保持独立。
3. 提交 `advancedDefinition` 时指定 `formatVersion=2`、`requiredCapabilities=["runtime/2"]`，省略 `definition`。升级或修改须提交匹配的 etag 和完整新图，显式指定 `?updateMask=advanced_definition`。读取草稿与所选版本，确认理解全部能力后，按接口要求在预览、发布、回滚和启用时回传 `capabilityDigest`。摘要不授予权限。紧急停用无需新摘要。
4. 监测 `iot_rule_catalog_blocked_total{reason="version"}` 和 `iot_rule_scope_gaps_total{reason="version"}`。出现 [IotRuleScopeStale](runbooks/rule/iot-rule-scope-stale.md) 时检查副本配置。能力不足会阻断该租户整代目录，持有输入的消费者可能仍在续期。摘除并替换不兼容副本，待兼容副本重新领取，核对积压和任务期限。禁止手工确认未处理的消息。
5. 回退先关闭新写入口，保留兼容读者。可按绑定回滚到已核验的第一版，第二版草稿仍保留。核查草稿、历史版本、目录保留范围内的发布、任务、等待、游标和状态引用。存在任何第二版引用时保持开关和兼容程序，前滚修复。不得通过删除检查点或重放控制回退。

## 6. 日常巡检和故障恢复

### 6.1 分区维护和孤儿核查

每天 UTC 00:10、00:20、00:30、00:40 分别检查 scheduler、rule、alarm、notify 的维护作业。下列只读检查适用于完成首轮调度的集群，允许计划延迟与作业收尾，要求最近一次成功距今小于 26 小时。首次调度前另核迁移和实际分区。

```bash
set -euo pipefail
for short in sched rule alarm notify; do
  kubectl -n "$ns" get cronjob "${release}-part-$short" -o json |
    jq -e '(.status.lastSuccessfulTime | fromdateiso8601) as $t |
      (.spec.suspend != true) and ($t <= now) and ((now - $t) < 26 * 3600)'
done
```

失效先查事件、迁移身份、锁、磁盘与上次 Job 结果。确认无同类运行实例后，在维护窗口内按失败项执行目标版本的 `migrate partitions`。本地由 `make partitions` 执行。检查连续三个月的物理分区、范围、RLS、应用写权限和孤儿数量。涉及去重、核销和保留义务的旧分区不可强删。

UTC 02:00、02:05、02:10、02:15 分别复核 rule、alarm、data、notify 的 `orphan_check`。检查最近应运行日、最后完成水位、审计与孤儿数。由恢复循环按原进度补漏，禁止给巡检身份授予 DDL 或跨库修复权限。

### 6.2 发生故障时

| 故障及入口 | 处置顺序 | 恢复证据 |
|---|---|---|
| [来源计划水位](runbooks/processor/iot-processor-plan-pressure.md) | 70% 限流，80% 停止新增接入。无法容纳当前未决写入时更早停止。冻结来源异常分区的回收，查计划、原位置、实写和维护租约 | 核对已选结果和关闭边界，只有维护身份按已登记的关闭范围清理。禁止根据单个拒绝码推断成功 |
| [检查点滞后](runbooks/data/iot-data-checkpoint-stalled.md) | 超过 15 秒持续 1 分钟预警，超过 5 分钟或源代不可核实时立即升级。定位首个实际缺位，对照原上行、脚本转存、回执与事件写入。禁止人工填位和裸重放回执 | 原切点三段实际前缀完整。写入健康证明、镜像探针和真实覆盖均恢复 |
| [窗口缺口](runbooks/data/iot-data-mirror-coverage-lost.md) | 停用相交窗口，保留同一故障修复编号和原目标时刻。核实同路由原始、镜像与保留期限。原语义不完整则标记 GAP | 原始资料可信、完整批次核对无误后才切换指针。迟到的旧代不能覆盖新代，重算不能再次触发业务动作 |
| [执行摘要未核销](runbooks/rule/iot-rule-archive-unverified.md) | 先看 RULE_EXEC 余量、写端、消费积压和原 PubAck。存储达 70% 限制准入，85% 禁止扩大范围，95% 暂停相关输入。冲突封存，未知只查证 | 只有同一原记录逐项 MATCH 才释放原文。缺失项按下文的补发边界处理 |
| [定时与告警](runbooks/alarm/README.md) | 按原动作、信号序号、托管修订、到期意图和桶成员核查。DOMAIN 漏项按租户连续变更序号向 alarm 补查。超过 30 天来源保留或序号倒退则隔离 | 升级、封桶和通知请求均可按原键核实。禁止逐成员补发已合并的通知 |
| [转发和订阅](runbooks/rule/README.md) | 先隔离慢目标，分别核实目标、租户、组和整流预算，保留原报告。SUB 检查保留头、分组位置、租约和缺口 | 健康目标正常接管，未知只核对。订阅跳过缺口须经客户确认及授权 |
| [通知异常](runbooks/notify/README.md) | 停相关渠道与测试身份，区分未送、已写出、受理和最终回证。对账签发、厂商记录、接收端和费用。错收按安全事件升级 | 已成功分支无重发。结果不明未自动重试，撤权生效。真实渠道和计费复验另取授权 |
| [网络和身份](runbooks/infra/README.md) | 遇到实际越权时立即收回派发和签发能力，撤销受影响凭据并关闭连接。保留策略版本、地址分类、CNI 日志与尝试摘要。IAM、范围或解密不可验证时拒绝新效果 | 分别验证应用拒绝、网络拒绝、合法正例和跨组反例。安全负责人确认后才恢复 |
| [积压、隔离和死信](runbooks/mq/README.md) | 先查总线仲裁、磁盘、ACL、PG 主从和 outbox 隔离。核对原意图、当前授权、版本和已接管记录 | 恢复原消费者并逐项对账。SINK、SUB、NOTIFY、RULE_EXEC、回执、任务、新业务 DOMAIN 与巡检消息均禁止裸重放 |

**关闭边界不明时**，暂停计划清理和旧写端，核实 PG 的维护意图、租约版本、原 guard 序号及目标。只在有审计的停写窗口，以授权身份运行以下只读命令，`$new_evidence` 指向受控目录中尚不存在的文件。

```bash
iotctl --config "$config" nats guard-evidence --out "$new_evidence"
```

把导出的来源代、各分区实际 guard 序号、`retired_through` 与 PG 提交逐项对照。若旧代中断或证据不一致，冻结清理并审计缺口。该命令不会更新 guard。禁止用其他流的序号覆盖保护位置，禁止重新初始化已生效的保护流。

**转发和告警通知补偿**默认关闭。转发指针按[转发受控修复](p3-sink-repair.md)执行。告警通知按 [alarm 消费与死信](../design/alarm.md#102-消费与死信)核对原流代、消息、业务意图、当前授权和接管证据。只有双人独立核验、审批仍在 15 分钟内、两次均明确缺少对端接管，才由 alarm 的受控 `repairs` 入口按原文补偿。保留原业务键和 `ce-id`，同一次补偿重试复用 `<mid>-r<n>`。再次查证接管和审计，结果不明、已接管或已过期均停止。

**摘要补发边界**由 rule-eval 的受审计后台任务执行。未获原 PubAck 时只修原发布链。普通积压先恢复消费。只有距最近 PubAck 严格超过 10 分钟、权威复查仍明确 MISSING、目的端可用、没有未决补偿且授权有效时，才可以按原记录、时间、ID 和字节补发。通信重试沿用原补偿编号。满 30 天仍未核销则停止自动补发，逐项登记 GAP 和审计。只能核销摘要，禁止再次执行规则、指令、告警或通知。

## 7. 发布回退与隔离恢复

### 7.1 可兼容的回退

未启用新业务时维持入口限制并重新部署已审定的兼容摘要。已接管新义务时先冻结新增派发，核实旧版本可读已落库的状态、密文、定时任务、首次计划、事件和归档。只有兼容版本才可用第 4.2 节完整升级命令重新部署。继续保留新版安全策略、数据库结构、公钥和处理能力。不能兼容时隔离受影响的路径并前滚修复。

- 退出旧代 writer 或 processor 前，先停用依赖其证明、镜像和窗口的判断。封存覆盖终点，按第 3 节撤销旧连接。保留可处理原计划、脚本、回执和双写的版本，直至逐项收敛。禁止让不识别来源计划的版本接管未完成上行。
- 迁移转发租户前，冻结该租户新转发，排清旧组待发、未确认和结果未知项或完成隔离。先移出旧组并撤权，再加入新组并验证实际身份和交付。最后一个租户迁出时按排空流程退役旧流，禁止渲染空 Subjects 或双写两组。
- 已写出的通知和指令不会随镜像回退而撤回。保留对账、撤权与受控查询能力。全部 eval 停止时须按最短余量限制上游，Interest 未确认消息仍会占用 EVENTS。

### 7.2 需要还原存储时

1. 隔离旧集群写入、调度、签发和出站。恢复场地禁用扩缩、定时作业与常驻写入，首先只允许审计和只读核对。验证旧证书、令牌、密钥和既有连接不能在恢复场地继续派发。仅关闭 Ingress 无法停止后台动作。
2. 恢复 KEK 和 PG，逐库完成 PITR，检查 WAL 连续性、同步副本、迁移版本、分区、RLS、审计和去重。切换归档读端或恢复归档库之前，按[执行摘要核销](../design/p3-data.md#55-执行摘要核销)运行 `data archive-recovery status` 和 `begin`，确认冻结。再按备份恢复总线、TDengine 和 S3。列出每套存储的最后连续位置、恢复时刻和偏差。同一 UTC 时间不能证明跨库一致。
3. 复核停租、撤权、角色版本、三类授权代次与密钥。不可证明的租户冻结并重新授权。废弃旧短许可、旧选主租约和订阅票据。按 PG 重建 Valkey 和目录，检查组织范围、广播缺失及历史回退。
4. 暂停计划回收，核对原流身份、实际处理前缀、计划、回执与未决脚本。PG 发生回退时逐项检查已确认提交。无法证明来源连续则封存旧代并登记缺口。按第 3、4 节重新建立可信写入边界。PG 已核销但 TDengine 丢失且原文已释放时，先找完整可信备份，缺失则登记恢复缺口，禁止按摘要重构原文。仅在主库时间线、归档读端和真实留存范围已核清时，以新修订和核准的 UTC 可信下界执行 `data archive-recovery finish`。未证范围继续返回 `UNKNOWN`。
5. 对照 scheduler 游标、原绑定、动作、信号、订阅位置和各业务提交点。逐项分类为已完成、可安全继续、已终结、结果不明、事实缺失。已确认后被淘汰的 Interest 和 WorkQueue 消息不能假定仍有副本。结果不明和事实缺失的项目不得自动产生新效果。
6. 按第 5 节恢复消费者与持有者。先开查询、审计和回证，再开可核实的内部工作，最后按租户恢复派发。复核旧代与已成功分支重发数均为零。未核清项继续隔离，恢复后至少观察 30 分钟。

critical 5 分钟内确认，15 分钟未缓解升级服务负责人，30 分钟升级架构组。warning 30 分钟内确认，目标 4 小时缓解。保留首次告警、受影响范围、各阶段数量、执行人、恢复依据与未决清单。每季度至少一次隔离恢复演练，覆盖不同提交点、单份备份缺失、旧 KEK 不可用与容量不足。分别记录各存储最后可证位置、首次可读、首次可安全派发、追平时间和实测 RPO、RTO。单实例重启和本地功能用例不能代表生产灾备结果。
