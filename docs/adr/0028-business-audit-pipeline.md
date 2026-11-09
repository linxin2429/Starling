---
status: 已接受
date: 2026-11-09
decision-makers: 仓库所有者 + 架构组
---

# ADR-0028 业务审计由业务事务经 outbox 显式写入统一的 AuditRecord，按字段敏感级别注解脱敏，iam 幂等落库

## 背景与问题

规范要求变更类操作产生业务审计（前后值、敏感字段脱敏），经 outbox → AUDIT 流 → iam 存储，保留 ≥ 180 天、只追加（API-124、SEC-120、LOG-01）。P0 结束时：

- 没有审计消息的 proto（messaging-nats 写「随 iam 落地定义」）；
- `AuthRule.audit` 注解没有任何代码读取，grpcx 拦截器也拿不到业务事务与前后值；
- 脱敏规则没有定义；
- 没有租户的平台级操作如何落库、iam 自己的审计走哪条路径都没定。

问题：审计记录的契约、产生方式、脱敏方式与落库方式是什么？

## 决策驱动因素

- 原子性：审计与业务数据同成同败（不能出现「改了没记」或「记了没改」）。
- 统一：所有服务一种消息、一条管道、一处存储。
- 不泄密：口令、密钥、令牌绝不进入审计，个人信息部分掩码。
- 幂等：至少一次投递下不产生重复记录。
- 低侵入：服务写审计的代码量小、可测试。

## 备选方案

- A：业务在事务内显式调用审计写入器（经 outbox），`audit: true` 注解作为契约并由测试强制；消息为 `iot.event.v1.AuditRecord`；脱敏依据新增的字段注解 `(iot.common.v1.sensitivity)`
- B：拦截器根据 `audit: true` 自动记录（请求与响应），在事务外直接发布
- C：各服务把审计写入自己的库，iam 定期拉取汇总

## 决策结果

选择：「A」。

落地约定：

1. 消息：`api/proto/iot/event/v1/audit_record.proto` 的 `AuditRecord`（id、source、tenant_id、actor、actor_tenant_id、session_id、method、permission、action、resource_type、resource_name、old_value / new_value（`Struct`）、changed_fields、truncated、result、error_reason、request_id、trace_id、client_ip、occur_time）。subject `audit.{svc}.{entity}.{action}`（`mq.AuditSubject`，entity / action 小写下划线），ce-type 固定 `iot.audit.record.created.v1`，`Nats-Msg-Id = id`。`tenant_id` 必填并与 `ce-tenant` 相同：针对某个租户的平台操作填被操作租户，不针对任何租户的平台运维填平台租户 ID；`actor_tenant_id` 取主体的 `htid`（代租户时）或 `tid`。`id` 与 `occur_time` 取自同一次时钟读数（`occur_time` 等于 UUIDv7 中的毫秒时间），ID 的时间前缀与分区键落在同一个月。NATS 授权保证只有服务 `{svc}` 能发布 `audit.{svc}.>`；唯一例外是 data-api 的 DLQ 重放（原 subject、原 `ce-id` 与消息体、`Iot-Replay` 头，每次重放写审计）。
2. 产生：biz 用例在 `Transactor.InTx` 内调用 `Auditor.Record`（biz 定义接口，data 实现），data 层经 `pkg/audit` 构造 `AuditRecord` 并用 `outbox.Writer.Add` 写入同一事务。操作者默认从 context 主体派生，也可显式传入：`system:*` 操作者（目录同步、seed、bootstrap、`iam user unlock`）映射为 `type = SERVICE`、`id = <iam / iam-seed / iam-bootstrap / iam-cli>`；认证类匿名方法（如 `ChangeExpiredPassword`）以被认证的用户为操作者，而不是 apigw 的服务主体。前后值取资源的 API 表示（proto），因此 service 层向 data 注入「领域模型 → proto」的转换。
3. 脱敏：新增字段扩展 `(iot.common.v1.sensitivity)`（`SECRET` / `PII`，`annotations.proto` 字段号 51003）。`pkg/audit`（新包，遗留 N-1）按描述符遍历：`SECRET` 字段替换为 `"******"`，`PII` 字段做部分掩码；`old_value` / `new_value` 各不超过 32 KiB，超出时只保留 `changed_fields` 涉及的字段并置 `truncated`。同一注解供日志脱敏与默认响应裁剪复用。
4. `audit: true` 的约束由测试保证：每个服务的 service 层测试遍历本服务 proto 中 `audit: true` 的方法，断言成功调用后为每个被改动的资源记录一条审计（级联变更——如禁用用户连带禁用其负责的应用——每个资源各一条；幂等的无操作调用——如重复禁用、重复注销——不记审计，测试按此断言）；P4 由 `pkg/audit` 提供拦截器补齐**失败操作**审计（事务外、可丢失的尽力记录）。P1 只记录成功的变更。
5. 落库：iam 的 durable `iam-audit`（AUDIT，`audit.>`）批量消费。先校验（纵深防御，不完全信任生产方自报）：`id` 等于 `ce-id`（MQ-33）；`source` 等于 subject 第 2 段；`tenant_id` 非空且等于 `ce-tenant`（以消息体为准）；`actor_tenant_id` 只能为空、等于 `tenant_id` 或等于平台租户 ID（只有平台租户的主体会跨租户操作，其余取值说明生产方自报不实）；`occur_time` 在接收时间前 30 天到后 5 分钟之内（下限覆盖 DLQ 14 天重放窗口与 outbox 隔离记录的处理时间，仍阻止回填更早的历史分区）；不满足即 `mq.Permanent` 进 DLQ 并告警。通过后 `WithTenant(tenant_id)`，`INSERT … ON CONFLICT (id, created_at) DO NOTHING`，`created_at` 取 `occur_time`，主键即幂等键（messaging-nats MQ-32「只追加写入」），不使用 inbox；插入未生效时在本租户内按 `(id, created_at)` 查询，查不到即冲突行属于其他租户（RLS 下不可见），计为 `duplicate_tenant_mismatch` 并告警。发生时间落在已删除或未预建的分区之外时转入 DLQ 并告警。
   - 平台租户副本：`actor_tenant_id` 为平台租户且 `tenant_id` 不是平台租户时（平台管理员代租户操作、平台运营管理某租户），在平台租户再写一份副本：`tenant_id` = 平台租户，`origin_tenant_id` = 原 `tenant_id`（被操作租户，供平台审计员过滤与 API 的 `AuditLog.tenant`），`actor_tenant_id` 保持原值，`source_id` 指向原记录；副本 ID 保留源 ID 的 48 位时间前缀，其余位由 `SHA-256("iot-audit-mirror" ‖ 源 ID ‖ 目标租户 ID)` 派生并设置 UUIDv7 的版本与变体位，重复投递幂等。平台审计管理员由此看到平台人员在各租户的操作，被操作租户也看到平台对它的操作。
6. iam 自己的变更同样走 outbox → AUDIT → `iam-audit`，不在业务事务内直接插 `audit_log`（统一路径与幂等语义）。登录日志不是业务审计：iam 在认证流程中直接写 `login_log`，不经 NATS。
7. 审计表只追加：迁移中撤销应用账号对 `audit_log` / `login_log` 的 UPDATE、DELETE、TRUNCATE；删除只能是 partman 按保留期 DETACH / DROP。表 owner 与 DBA 仍可修改且无篡改检测，登记为已知缺口，P4 按「租户 × 分区」实现哈希链或 WORM 摘要。

### 影响

**正面**

- 审计与业务原子；所有服务一种消息、一个消费者、一张表。
- 脱敏规则写在 proto 字段上，评审可见，代码不重复维护敏感字段清单。
- 幂等无需额外存储。

**负面**

- 每个服务都要在用例中显式写审计。缓解：`pkg/audit` 辅助函数 + 测试强制，代码量为每个用例一两行。
- P1 不记录失败操作。缓解：认证失败有登录日志；拒绝访问有访问日志与 `iot_authz_decisions_total`；P4 补拦截器。
- `annotations.proto` 新增扩展属于公共契约变更（只新增，`buf breaking` 兼容）。
- 跨租户操作的审计存两份，存储略增（只占全部审计的很小比例）。
- P1 的不可篡改只依赖权限撤销，不能防御表 owner 与 DBA。

### 确认方式

- api 模块测试解码 `api/testdata/events/` 中的 `AuditRecord` 样例（TEST-37）。
- iam 集成测试：重复投递只落一行（副本同样幂等）；`id` 与 `ce-id` 不符、`source` 与 subject 不符、`tenant_id` 与 `ce-tenant` 不一致、`actor_tenant_id` 为第三个租户、`occur_time` 越界的消息进 `dlq.iam.iam-audit`；29 天前的重放消息正常落库；`iam_app` 更新 / 删除审计行被拒。
- 各服务 service 测试：`audit: true` 方法与审计记录一一对应；`SECRET` 字段在审计中只出现掩码。

## 各方案优缺点

### A 事务内显式写入

- 好，因为原子、有前后值、可测试。
- 坏，因为需要业务代码配合。

### B 拦截器自动记录

- 好，因为零侵入。
- 坏，因为拿不到事务（与业务不原子）、拿不到变更前的值，且请求体可能含机密字段。

### C 各服务自存、iam 拉取

- 好，因为不依赖消息总线。
- 坏，因为违反数据单一归属与「iam 统一存储」，查询分散，保留期难以统一。

## 相关链接

- 设计文档：[docs/design/iam.md](../design/iam.md) 第 6.7、8.2、10 节
- [NATS 消息规范](../standards/messaging-nats.md) 第 6、9 节
- 改动记录：[0024 P1 iam 设计与契约冻结](../0024-iam-design-and-contracts.md)
