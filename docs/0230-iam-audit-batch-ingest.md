# 0230 iam 按租户成批写入审计记录

| 项目 | 内容 |
|---|---|
| 编号 | 0230 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [iam 设计](design/iam.md) 第 6.7、10 节，[ADR-0028](adr/0028-business-audit-pipeline.md)，[0210](0210-batch-device-status.md)，[P2 阶段验收](0184-p2-acceptance.md) 步骤 9 |

## 一、计划

### 1.1 背景与目标

指令完整档每秒下发 1000 条指令，持续 5 分钟，每条指令在事务内写一条审计。`iam-audit` 逐条处理，每条一个事务，单副本 4 个并发。压测期间 `AUDIT` 流每秒进入约 750 条，iam 每秒只写入约 340 条，峰值结束时积压约 20 万条，按此速率需要约 10 分钟才能清空。验收要求结束后 5 分钟内清空。

逐条事务的往返与提交是主要开销。目标：审计写入的事务数不随审计条数线性增长，每条记录的落库结果、错误处置与指标和逐条处理相同。

### 1.2 范围

- 做：`iam-audit` 改用 `pkg/mq` 的批量处理；同一租户的记录用一条多行 `INSERT` 写入。
- 不做：改变审计消息契约、校验规则、副本规则、DLQ 处置、指标名称与标签、配置项。

### 1.3 方案要点

```mermaid
flowchart TD
    Q["pkg/mq 交付一批<br/>至多 BatchSize 条，凑批至多 100 ms"] --> D["逐条解码与校验"]
    D -->|"非法"| R["该条返回永久错误，进 DLQ"]
    D -->|"平台人员跨租户操作"| S["逐条写入原记录与平台租户副本"]
    D -->|"其余记录，按租户分组"| B["每个租户一个事务<br/>多行 INSERT … ON CONFLICT DO NOTHING"]
    B -->|"全部新写入"| I["提交，逐条计 inserted"]
    B -->|"有主键冲突，或数据库拒绝"| F["回滚本组，逐条写入"]
    B -->|"其他错误"| T["回滚，本组退避重投"]
    F --> S2["逐条得出 inserted、duplicate、<br/>duplicate_tenant_mismatch 或 rejected"]
```

- **结果判定**：成批写入只处理「全部新写入」这一种结果。有冲突或被拒绝时整组回滚后逐条写入，由原有逻辑判定，因此一条坏记录只影响它自己。
- **租户隔离**：每个租户一个事务，一个租户写入失败不影响同批的其他租户。
- **消费参数**：一次交付的条数上限取 `audit.consumer.batch_size`（64），凑批至多 100 ms。每实例在途上限为 `BatchSize + 并发批数 × MaxBatch` = 64 + 4 × 64 = 320，3 个实例共 960，不超过 `MaxAckPending` 1024。审计查询没有秒级以内的可见性要求。
- **处理超时**：15 秒作用于整批。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam |
| API / proto | 无 |
| 数据库 / 迁移 | 无迁移；`audit_log` 由单行写入改为多行写入 |
| 事件契约 | 无 |
| 配置 / 部署 | 配置项不变；`audit.consumer.handle_timeout` 的作用对象由单条变为整批 |

### 1.5 风险与回滚

- 整组回退到逐条写入时，本次处理比原来多一次成批尝试。只有重投或坏记录会触发，按 64 条估算，时长远小于 15 秒。
- 批量处理的 span 以 link 关联各条消息，不再是每条消息 span 的子节点，与其他批量消费者一致。
- 回滚：还原本次提交，数据无需处理。

### 1.6 验证方式

- biz 单测：分组、整组新写入、冲突与拒绝回退逐条、暂时性错误只影响所属租户、跨租户操作仍写副本。
- data 集成测试：多行写入、冲突行数、坏记录整组拒绝、跨租户写入被 RLS 拒绝。
- 消费者装配集成测试。
- 指令完整档：最后一段结束后 5 分钟内审计积压清空。

## 二、实际改动

### 2.1 变更文件清单

**新增**

- `docs/0230-iam-audit-batch-ingest.md`：本记录。

**修改**

- `services/iam/internal/biz/audit_ingest.go`：`Ingest` 改为处理一批消息，按租户分组成批写入，冲突或拒绝时逐条写入。
- `services/iam/internal/biz/audit_ports.go`、`mock/mock_audit.go`：写入端口增加 `InsertAuditLogs`。
- `services/iam/internal/data/audit_write.go`：实现多行写入。
- `services/iam/internal/service/audit_consumer.go`：`HandleBatch` 替代 `Handle`。
- `services/iam/server/register_audit_consumer.go`：改用批量处理，凑批至多 100 ms。
- `services/iam/conf/conf.go`：更新三个消费参数的注释。
- `audit_ingest_test.go`、`audit_consumer_test.go`、`audit_write_integration_test.go`：覆盖分组、逐条回退、错误只影响所属租户与多行写入。
- `docs/design/iam.md` 第 6.7、10 节，`docs/standards/messaging-nats.md` 消费者登记表：说明批量处理。

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- iam 的 biz、service、server、conf 单元测试通过（`-race`）。
- `TestAuditLogWriter*` 与 `TestAuditConsumerIngest` 等审计集成测试通过。
- 指令完整档的结果记录在 [P2 阶段验收](0184-p2-acceptance.md) 步骤 9。
- `make ci` 通过。
- iam 模块完整集成测试通过（`-race`）。

### 2.4 遗留问题与后续事项

无。
