# 0027 P1 iam 前置 P-A2：pkg/audit 与分区权限钩子

| 项目 | 内容 |
|---|---|
| 编号 | 0027 |
| 日期 | 2026-11-09 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [iam 设计文档](design/iam.md) §6.7、§8.2「只追加」、§19（P-A2）、附录 A N-1、N-3；ADR-0028；[0026 P-A1](0026-pkg-identity-authz-hardening.md)（`htid`）；SEC-120、PG-60 |

## 一、计划

### 1.1 背景与目标

ADR-0028 规定：各服务在业务事务内经 outbox 显式写入统一的 `iot.event.v1.AuditRecord`，字段按 `(iot.common.v1.sensitivity)` 脱敏，iam 以主键幂等落库。iam 设计把「构造审计记录、脱敏、写入 outbox」的共用实现列为前置任务 P-A2（N-1）；同时，审计与登录日志表的「只追加」依赖撤销应用账号的 UPDATE / DELETE，而 partman 新建的分区经默认权限获得 DML，直接对分区执行的 UPDATE 不受父表 REVOKE 约束（N-3）。

目标：iam（T1 起）与全部业务服务用一两行代码即可在事务内写审计；按月分区表的新分区自动带上与父表一致的权限收紧。

### 1.2 范围

- **做**：
  - 新包 `pkg/audit`：
    - `Recorder.Record(ctx, tx, Entry)`：构造 `AuditRecord` 并经 `outbox.Writer` 写入同一事务；subject `audit.{svc}.{entity}.{action}`、ce-type `iot.audit.record.created.v1`、`Nats-Msg-Id` = 记录 ID；
    - ID 与 `occur_time` 取自同一次时钟读数（UUIDv7 的毫秒时间等于 `occur_time`）；
    - 操作者：`Entry.Actor` 可显式传入，不传时从 ctx 主体派生（`actor_tenant_id` 取 `htid`，否则 `tid`）；`SystemActor(name)` 生成 `system:*` 操作者（`type = SERVICE`、`id = name`）；
    - 方法、权限码、请求 ID、追踪 ID、可信客户端 IP 自动取自 ctx（gRPC 方法名与 `(iot.common.v1.auth)` 注解、`grpcx.RequestID`、OTel span、`grpcx.ClientInfoFrom`）；
    - 脱敏 `Redact`：`SECRET` 字段替换为 `"******"`，`PII` 字段部分掩码（`MaskPII`）；嵌套消息、repeated、map 递归处理；
    - `old_value` / `new_value` 各 ≤ 32 KiB，超出时只保留 `changed_fields` 涉及的字段并置 `truncated`；`changed_fields` 未给出时按前后值逐字段比较生成；
    - 跨租户副本 ID 的派生函数 `MirrorID`（ADR-0028 第 5 条，供 iam-audit 使用）；常量 `PlatformTenantID`。
  - `pkg/db.PartitionSpec.Grants`：新建分区时在同一请求中执行的 GRANT / REVOKE（权限名白名单、角色名按标识符校验），iam 用于撤销应用账号对 `audit_log` / `login_log` 分区的 UPDATE、DELETE、TRUNCATE。
  - CHANGELOG。
- **不做**：
  - 失败操作的审计拦截器（P4）；审计哈希链（P4，N-10）；
  - iam 的 `Auditor` 端口与 `iam-audit` 消费者（T1、T6）；
  - 已存在分区的权限补救（iam 的分区全部由 partman 创建；其他服务接入时如有需要另行处理）。

### 1.3 方案要点

```mermaid
sequenceDiagram
  autonumber
  participant B as 业务用例（biz）
  participant D as data 层 Auditor 适配器
  participant R as audit.Recorder
  participant W as outbox.Writer
  participant P as PostgreSQL（同一事务）
  B->>D: InTx 内 Record(entry)
  D->>R: Record(ctx, tx, Entry{租户, 实体, 动作, 资源, 前后值})
  R->>R: 一次时钟读数 → UUIDv7 + occur_time；主体 → Actor / actor_tenant_id
  R->>R: Redact（SECRET 掩码、PII 部分掩码）→ Struct；超 32 KiB 截断
  R->>W: Add(tx, Event{audit.svc.entity.action, iot.audit.record.created.v1, ID})
  W->>P: INSERT mq_outbox
```

1. **ID 与时间**：`occur := clock.Now().Truncate(ms)`，ID 按 RFC 9562 用 `occur` 的毫秒时间 + 随机数构造 UUIDv7（新增 `idgen.NewV7At`），`AuditRecord.occur_time` 与 ce-time 都取 `occur`。
2. **脱敏实现**：克隆消息后按描述符递归修改敏感字段（字符串字段直接替换；bytes 字段替换为掩码字节；其他标量类型清零），再用 protojson（`UseProtoNames`）转为 `Struct`，Timestamp 等知名类型得到标准 JSON 表示。
3. **PII 掩码**：邮箱保留本地部分首字符与域名（`a***@example.com`）；长度 ≥ 11 的其他值保留前 3 后 4（手机号 `138****5678`），7～10 保留前 2 后 2，3～6 保留首尾各 1 个字符，≤ 2 全部掩码。
4. **截断**：两个值各自序列化后超过 32 KiB 时只保留 `changed_fields` 的顶层字段；仍超限则置空；任一截断都置 `truncated = true`。
5. **分区权限**：`PartitionGrant{Revoke, Privileges, Role}` 在 `NewPartman` 校验（权限只允许 SELECT / INSERT / UPDATE / DELETE / TRUNCATE / REFERENCES / TRIGGER，角色名为小写标识符），在 `create` 的同一条多语句请求中执行，与建分区原子生效。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无业务服务；iam（T1、T6）与后续服务使用 |
| API / proto | 无 |
| 数据库 / 迁移 | `pkg/db` 新增可选的分区权限语句；未配置时行为不变 |
| 事件契约 | 按 0024 冻结的 `AuditRecord` 契约生产，不改契约 |
| 配置 / 部署 | 无 |
| pkg | 新增 `pkg/audit`、`idgen.NewV7At`；`db.PartitionSpec` 新增字段 |

### 1.5 风险与回滚

| 风险 | 缓解 |
|---|---|
| 脱敏遗漏（字段未标注 `sensitivity`） | 由各服务的 service 测试断言 `SECRET` 字段只出现掩码（ADR-0028 确认方式）；本包单测覆盖嵌套、repeated、map |
| 审计记录过大拖慢 outbox | 32 KiB 上限与截断；超限只保留变更字段 |
| 权限语句写错导致建分区失败 | 与建分区同一请求原子执行，失败时分区也不创建，partman 报错并告警；集成测试覆盖 |

回滚：还原本提交（纯新增与可选字段）。

### 1.6 验证方式

- 单测：`Record` 产出的 outbox 事件（subject、ce-type、ID = 记录 ID、ce-tenant、ce-time）与 `AuditRecord` 各字段；ID 时间 = `occur_time`；主体派生（普通用户、代租户 `htid`、服务主体）与显式操作者；缺少主体 / 租户非法 / entity 非法时报错；脱敏（SECRET、PII、嵌套、repeated、map、bytes）；截断；`changed_fields` 自动比较；`MirrorID` 的确定性、时间前缀与版本位；`MaskPII` 表驱动。
- partman 单测（生成的语句与校验）与集成测试（应用账号直接 UPDATE / DELETE 新分区被拒、INSERT / SELECT 正常）。
- `make test-integration`（pkg/db）后 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0027-pkg-audit-and-partition-grants.md` | 本改动记录 |
| 新增 | `pkg/audit/audit.go` | `Recorder`（`NewRecorder`、`Record`、`Build`）、`Entry`、`Actor`、`ActorFrom`、`SystemActor`、`EventWriter`、常量 `CEType`、`PlatformTenantID` |
| 新增 | `pkg/audit/redact.go` | `Redact`、`MaskPII`、`ChangedFields`、`Mask`、`MaxValueBytes`；截断逻辑 |
| 新增 | `pkg/audit/mirror.go` | `MirrorID`（跨租户副本 ID 派生） |
| 新增 | `pkg/audit/audit_test.go` | 记录内容、操作者派生（用户 / 代租户 / 系统 / 不可信客户端信息）、校验、脱敏（标量 / bytes / repeated / map / 嵌套 / 机密消息）、PII 掩码、截断、变化字段、副本 ID |
| 新增 | `api/proto/iot/testing/v1/sensitive.proto` 与生成代码（`api/gen/go/iot/testing/v1/sensitive.pb.go`、`api/gen/openapi/iot/testing/v1/sensitive.swagger.json`） | 框架测试用消息 `SensitiveSample` / `SensitiveChild`，覆盖各类敏感字段形态 |
| 修改 | `pkg/idgen/idgen.go`、`pkg/idgen/idgen_test.go` | `NewV7At`：按指定时间生成 UUIDv7 |
| 修改 | `pkg/db/partman.go` | `PartitionSpec.Grants`、`PartitionGrant`；`NewPartman` 校验，`create` 在同一请求中执行 |
| 修改 | `pkg/db/partman_test.go`、`pkg/db/db_integration_test.go` | 生成语句与校验用例；集成测试断言应用账号直接 UPDATE / DELETE / TRUNCATE 新分区被拒 |
| 修改 | `CHANGELOG.md` | Added 条目 |

### 2.2 与计划的偏差

- 计划外新增测试专用 proto `iot.testing.v1.SensitiveSample`：iam 的消息没有覆盖 bytes、非文本、map、机密嵌套消息等全部形态，放在 `iot.testing.v1`（只供框架测试，业务代码不得使用）。
- 新增 `idgen.NewV7At`（计划写在 1.3 节第 1 点，文件归属不在 P-A2 列表内）：按时间生成 UUIDv7 是通用能力，放在 `idgen` 比放在 `audit` 内部更合适。
- `MaskPII` 规则在实现中修正：最初的「长度 ≥ 7 保留前 3 后 4」在长度为 7 时不掩码任何字符，改为 ≥ 11 保留前 3 后 4、7～10 保留前 2 后 2（1.3 节已同步）。
- 新增导出函数 `ChangedFields`（供 iam 在只需要变化字段时复用）。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `go test -race ./audit/ ./idgen/ ./db/`（pkg） | 通过 |
| `go test -tags integration ./db/ -run TestPartmanIntegration`（pkg） | 通过：新分区启用 RLS，应用账号直接 UPDATE / DELETE / TRUNCATE 分区返回 PERMISSION_DENIED |
| `make proto`、`make lint-proto` | 通过（新增测试 proto） |
| `make ci` | 通过（exit 0）：pkg 覆盖率 96.30%，变更行覆盖率 97.01%（260/268），gitleaks 无泄露 |

### 2.4 遗留问题与后续事项

- iam T1：data 层 `Auditor` 适配器包装 `audit.Recorder`；`audit_log` / `login_log` 的 `PartitionSpec.Grants` 撤销应用账号的 UPDATE、DELETE、TRUNCATE。
- iam T6：`iam-audit` 消费者用 `audit.MirrorID` 与 `audit.PlatformTenantID` 写平台租户副本。
- P4：失败操作审计拦截器、审计哈希链（N-10）。
