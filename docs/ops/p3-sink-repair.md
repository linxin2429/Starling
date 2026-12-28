# 规则转发端点验收与指针补偿

适用于 `rule-eval` 与 `rule-sink-<组>`。先按 [P3 升级与回退](p3-upgrade.md) 核实放行范围、部署身份和流拓扑。协议、目标和复核时限见 [规则转发设计](../design/rule-sink.md)。

## 1. 开通目标前的核验

默认 `sink.endpoints` 和 `sink.repairs` 均为空。租户出现在 `rollout.external` 后仍需满足业务授权和本组的端点许可。每组独占服务身份、PG 登录、NATS 账号、流和网络策略。租户只能分配到一个组。

1. 核对 `sink.group`、`sink.tenants` 与部署声明 `sink.bindings`。多组 eval 用 `sink.routes` 逐组配置，工作进程只持本组的数据。部署声明示意为 `north=<租户一>,<租户二>;south=<租户三>`。空端点的路由不会自动启用协议。
2. 双方核对 `route_revision`、`policy_revision`、`deny_cidrs`、固定主机与端口、每个主机的 `cidrs` 和 `resources`。迁组时推进路由修订，端点、资源、去重保证、验收记录或地址清单有变动时推进策略修订。同步更新网络策略，阻断平台地址、宿主、集群和元数据服务。HTTPS 禁用代理、跳转及自动重发。DNS 全部答案都须落在同一批准集合中。
3. 在隔离环境用接收方的测试资源和临时专用身份核实 TLS、签名、权限、格式、持久接收、重复键、同键异载荷、连接中断和查证。记录版本、测试端点、接收方结果、负向流量证据与验收批次。容器测试只证明相应的协议与应用行为。目标环境仍要从实际工作组验证 CNI 允许的路径和禁止路径的零到达。不得用试连作为写入授权。
4. 在获准的端点同时设置 `verified: true` 与 `verification_id`，目标修订引用相同的验收批次。未经实测的端点保持禁用。`dedup_mode` 默认 `NONE`，只有验收确认条件写入或接收方持久去重时才分别设 `CONDITIONAL`、`RECEIVER`。同时设置 `dedup_retention`，例如 `720h`，范围为 30 至 365 天。目标承诺不能超过端点验收值。仅在接收方能跨重启、跨会话保持业务键去重时启用相应保证。
5. 保存目标草稿，使用只写的凭据接口设置独立签名密钥和传输身份。测试只读探测，查看 `POLICY/DNS/TCP/TLS/AUTH/RESOURCE` 六阶段状态。`write_verified=false` 表示此次操作没有发起写入。通过复核后再发布目标、绑定规则和按租户开启实际交付。撤销密钥时先禁止新许可，核实在途写入与已形成的结果。

单条交付只使用一个获批资源。下表给出配置中 `protocol` 的拼写、固定 TLS 端口、`resources` 中单个键的构成及验收重点。表中的业务 ID 沿用原动作 ID。

| 协议 | 端口 | 资源键 | 最低验证项 |
|---|---:|---|---|
| `webhook` | 443 | 绝对路径 | HEAD 只读探测，固定 POST 载荷与签名，完整 2xx，超限和回包丢失保留未决 |
| `kafka` | 9093 | topic | mTLS，每个返回的 broker 均需审批。固定分区键、幂等生产者、同步副本与 offset |
| `rabbit` | 5671 | `vhost:exchange:routing_key` | 被动声明，持久消息，mandatory 退回优先于发布确认 |
| `mqtt` | 8883 | topic | MQTT 5、QoS 1、禁止 retain、独立 ClientID，核对 PUBACK 原因码 |
| `nats` | 4222 | `stream:subject` | 外部 TLS-first JetStream，精确流与 subject，核对 PubAck，禁止使用内部账号 |
| `redis` | 6380 | 键前缀 | 单点 TLS、最小 ACL、持久化和防驱逐保证，SET NX 后按键比对 |
| `postgresql` | 5432 | `database.table` | 主库、预建列及 `(target_id,message_id)` 唯一键，参数绑定与提交确认 |
| `mysql` | 3306 | `database.table` | InnoDB、严格模式、相同唯一键与摘要核对，拒绝其他键的重复冲突 |
| `tdengine` | 443 | `database.table` | HTTPS taosAdapter，预建毫秒精度子表，时间戳和消息 ID 复合键。Base64 载荷列至少 43692 字节 |
| `clickhouse` | 443 | `database.table` | 预建固定列，JSONEachRow 同步写，检查异常头和完整响应 |
| `elasticsearch` | 443 | 物理索引名 | 固定 mapping，Bulk create 逐项核对，409 读取相同索引和 ID 的摘要 |
| `influx` | 443 | `org/bucket/measurement` | OSS v2 独占 series，固定纳秒写入时间和完整字段，核实 204 |
| `archive` | 443 | `region/bucket/prefix:probe_key` | S3 兼容条件写、SigV4、HEAD、服务端 SHA-256 与对象元数据，要求 `CONDITIONAL` |

## 2. 识别真正的指针缺失

`SINK_<组>` 中已有 PubAck 且超过 60 秒没有接管记录，只会触发核对。超时本身不能证明消息已丢失。指针补偿仅适用于丢失的内部指针，接收方响应丢失走第 4 节的业务核对。

1. 查 `iot_rule_sink_dispatch_oldest_seconds` 的 `publish/takeover/report`，对照 `iot_rule_sink_dispatch_total`、组健康、预算、PG、IAM、密钥服务和审计积压。优先修复消费停滞、流满、租约或依赖故障。已存在的原消息应由原 durable 正常恢复。
2. 由获授权的独立核验人员在受控运维环境向当前 JetStream leader 查询原流、创建时间和首次已确认的物理序号。核对集群、账号、流配置、durable 进度和副本健康。只有同一代流确定返回原位置消息缺失时，才生成缺失报告。切主、超时、无权限、流重建、证据冲突均须中止。eval 只需本组流 INFO 权限，禁止为修复授予它 MSG.GET。
3. 独立核验 DLQ、隔离记录、同业务 ID 的其他物理副本和未结束重放。发现可以继续处理的副本或隔离原因尚未排除时，停止补偿并处理原记录。
4. 在租户上下文下读 PG 主库，核对 `rule_action` 仍处于 `WAITING`、无已接收时间、无活动租约、无下游修订和人工重试，且截止时间仍有效。核对 `rule_sink_dispatch` 为 `PUBLISHED`，原组、流出生时间、序号、路由、策略和 `wire_digest` 均一致。确认 `rule_delivery` 无同动作接管记录，目标修订、权限、冻结材料、发送代次有效。发现接管、终态、旧代或资料缺失时中止。
5. 把缺失、DLQ、PG 三份脱敏报告分别归档，记录各自的 SHA-256。第二人独立检查原始证据、授权范围与变更单，并批准单项限时修复。部署配置的写权限等同补偿审批权限，只允许审核后的交付流程修改。应用校验审批身份、时间和摘要格式，原始报告真实性由部署审核流程核实。不得把原文、凭据或签名粘贴进配置或工单。

## 3. 单项审批与结果核对

仅将审批条目挂载到 `rule-eval` 的 `sink.repairs`，最多 64 项。以下 YAML 是字段模板，尖括号必须替换成工单中的实际值，数字不加引号。所有 ID 用规范小写 UUID，摘要用互异的 64 位小写十六进制非零值。

```yaml
sink:
  repairs:
    - approval_id: <本审批的唯一 UUIDv7>
      inspector: <核验者 UUID>
      approver: <另一名审批者 UUID>
      tenant: <原租户 UUID>
      action_id: <原动作 UUIDv7>
      stream: SINK_<组>
      stream_created_ns: <原流创建时间 Unix 纳秒>
      publish_seq: <原 PubAck 序号>
      route_revision: <原路由修订>
      policy_revision: <原策略修订>
      wire_digest: <原指针字节 SHA-256>
      missing_digest: <原位置缺失报告 SHA-256>
      dlq_digest: <死信与隔离检查报告 SHA-256>
      pg_digest: <租户主库核验报告 SHA-256>
      checked_at_ms: <最初核验时间 Unix 毫秒>
      approved_at_ms: <审批时间 Unix 毫秒>
      expires_at_ms: <审批失效时间 Unix 毫秒>
```

核验时间至少晚于原 PubAck 落账 60 秒。核验时间不晚于审批时间，失效时间晚于审批时间且距最初核验不超过 15 分钟。复核者与审批者必须不同。时钟失准或时间不足时中止本次审批。禁止延长原动作截止时间。

1. 按已批准的部署流程更新 eval。它复验流创建身份、原动作授权和外部放行条件，在事务内交叉校验原意图与接管状态，写入 `rule_replay` 和 `sink.repair` 审计再调度发布。原动作、`ce-id`、事件时间、指针字节和摘要保持不变。新物理消息使用 `Nats-Msg-Id=<mid>-r<n>`，同一次补偿的网络重试沿用该编号。
2. 在审批有效期内核实 `rule_replay.id=approval_id`、`reason=SINK_MISSING`、审计 ID 和补偿序号。重复部署同一项不会再分配新编号。若尚未进入补偿，检查授权、失效时间、流身份和并发接管。禁止手工重置发布状态或直接向 broker 发布。
3. `rule_replay.status=CONFIRMED` 只表示本次物理发布已确认。还须核实首次有效接管、唯一 delivery、交付结果、动作回写与预算归还。确认告警恢复后恢复 `sink.repairs: []` 并保留审计链。失效或失败审批也应及时撤下。若新发布也确实丢失，需重新独立取证和审批。

## 4. 结果未知和回退

对已接管的 `SENDING`、`UNKNOWN` 或多次尝试存在未决证据的动作，先检查尝试 ID、租约、写入时间和授权代次。只读核对只能查原目标和原业务键。后续 4xx、撤权、查询超时或过期不能消除先前未决写入。不能确定原结果时保留证据，禁止强制重发、删除 inbox 或换业务 ID 规避去重。查证窗口结束后保留结案和审计，串行目标按设计阻断后继。

出现非预期出站时先撤回对应租户的外部放行，停用受影响目标，必要时紧急吊销密钥并收紧出口策略。检查全部副本配置和工作组网络流量，保留历史核对、结算、审计与原 durable。回退审批配置只停止尚未受理的补偿。已登记的修复按原 ID 跟踪，不得删除补偿记录。越权连接、异常授权和泄露证据按安全事件升级。
