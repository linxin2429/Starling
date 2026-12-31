# 0372 死信命中去重窗口时仍至少触发一次 OnDeadLetter 回调

| 项目 | 内容 |
|---|---|
| 编号 | 0372 |
| 日期 | 2027-01-01 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [apigw 设计](design/apigw.md) §9、§12、§18，[ADR-0031](adr/0031-apigw-token-revocation.md)，[0038](0038-apigw-design.md) |

## 一、计划

### 1.1 背景与目标

`pkg/mq` 消费者在 `deadLetter` 与 `onAdvisory` 路径中原本仅在首次写入 DLQ（`dup == false`）时调用 `notifyDeadLetter`，且 `deadLetter` 在 `TermWithReason` 之后才调用回调。若进程在 `publishDLQ` 成功之后、执行 `OnDeadLetter` 或 `Term` 之前崩溃退出，后续重投或 `MAX_DELIVERIES` 通告补转会命中 DLQ 2 分钟去重窗口（`dup == true`）并直接返回，导致 `OnDeadLetter` 永远不被触发。对于 `apigw-dom-token`，这意味着吊销事件进入死信后未能覆盖纪元，相关访问令牌仍可使用到过期（最长 15 分钟）。

目标是将 `ConsumerSpec.OnDeadLetter` 明确为「至少调用一次且幂等」，闭合「写 DLQ 后崩溃跳过回调」的窗口，同时保持 `ResultTerm` 语义且不重复计入 DLQ 指标，并补充单元与网关集成回归测试。

### 1.2 范围

- 做：
  - 修改 `pkg/mq/consumer.go` 的 `deadLetter`、`onAdvisory` 与 `ConsumerSpec.OnDeadLetter` 契约注释。
  - 在 `pkg/mq/consumer_test.go` 新增 `deadLetter` 与 `onAdvisory` 去重命中回归用例，并更新 `TestConsumerMaxDeliveriesAdvisory` 回调计数断言。
  - 在 `services/apigw/server/register_revocation_integration_test.go` 新增 `TestRevocationDuplicateDLQResetsEpoch` 集成测试。
  - 核查全仓全部 `OnDeadLetter` 调用方的幂等性与非阻塞语义。
  - 更新 `docs/design/apigw.md`（§9、§12、§18 P-B）并从 `docs/open-issues.md` §1.1 移除该条目。
- 不做：
  - 不修改 `docs/design/tla/messaging/DeadLetter.tla`（该模型明确省略去重窗口与回调，21 份配置均保持通过）。
  - 不修改 `OnDeadLetter` 现有各调用方实现（核查确认全部已天然幂等且非阻塞）。

### 1.3 方案要点

- **先回调、后终止，且覆盖 `dup == true`**：在 `deadLetter` 中，`publishDLQ` 成功后立即调用 `c.notifyDeadLetter(ctx, class)`，随后执行 `TermWithReason(reason)`；当 `dup == true` 时仍返回 `ResultTerm`，不重复增加 `iot_mq_dlq_messages_total` 与 `ResultDLQ`。在 `onAdvisory` 中，`publishDLQ` 成功后同样无条件调用 `c.notifyDeadLetter(ctx, DLQReasonAdvisory)`，当 `dup == true` 时直接返回而不重复计入 `ResultDLQ`。批量转存路径（`pkg/mq/batch.go`、`pkg/mq/settle.go`）统一经由 `deadLetter`，一并覆盖。
- **全仓 5 处 `OnDeadLetter` 调用方幂等核查**：
  1. `services/apigw/server/register_revocation.go`（`apigw-dom-token`）：`epochDLQ.Trigger()` 投递缓冲为 1 的通道，后台执行 `d.epochs.Reset`，幂等且向安全方向收敛（ADR-0031）。
  2. `services/apigw/server/register_revocation.go`（`apigw-dom-tenant`）：`tenantDLQ.Trigger()` 经缓冲为 1 的通道触发 `RebuildNow`，带 singleflight、最小间隔与单调版本合并。
  3. `services/connector/internal/data/nodecontrol/domain.go`（`connector-dom-device`）：`d.onDeviceDeadLetter` 经缓冲为 1 的通道触发 `ResetGenerations`，幂等。
  4. `services/connector/internal/data/nodecontrol/domain.go`（`connector-dom-tenant`）：`services/connector/internal/biz/tenants/cache.go` 的 `triggerRepair()` 经缓冲为 1 的通道触发全量重建，幂等。
  5. `services/rule/internal/service/workflow/consumer.go`（`rule-*`）：`s.Metrics.Blocked(ctx, "SOURCE_DEAD_LETTER")`（nil 安全计数器，无精确计数告警）加 `s.Intake.alert()`（缓冲为 1 的通道合并触发），幂等非阻塞。
- **TLA+ 说明**：`docs/design/tla/messaging/DeadLetter.tla` 覆盖 `TermAfterStore`、`Settled`、`AlwaysArchived` 不变量并明确省略去重窗口与回调；本次未改变消息提交点与转存协议，所有 21 份 TLC 配置保持通过。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | `pkg/mq` 及全部使用 `OnDeadLetter` 的消费者（apigw、connector、rule）；同一死信消息在去重命中或通告补转时可能多收到一次回调，均已验证幂等非阻塞 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无（不改变 DLQ 消息格式、去重键与指标口径） |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

- **风险**：若后续新增非幂等或阻塞的 `OnDeadLetter` 回调实现，重复调用可能放大副作用。已在 `ConsumerSpec.OnDeadLetter` 注释中明确「至少调用一次、须幂等、不得阻塞」的契约。
- **回滚**：还原 `pkg/mq/consumer.go`、对应测试与 `docs/design/apigw.md` 即可回滚。

### 1.6 验证方式

- 修复前在原实现上运行 `TestConsumerDuplicateDLQStillCallsOnDeadLetter`，确认 `deadLetter` 与 `onAdvisory` 两个去重子用例均因未触发回调而失败。
- 修复后运行 `pkg/mq/...` 单测与 `services/apigw/server` 集成测试 `TestRevocationDuplicateDLQResetsEpoch`。
- 完整 `make ci` 与全仓 `make test-integration` 在本批次最后一轮统一执行（`AGENTS.md` §2.4）。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0372-dlq-dup-callback.md` | 本次改动记录 |
| 修改 | `pkg/mq/consumer.go` | 更新 `OnDeadLetter` 契约为至少一次且幂等；`deadLetter` 与 `onAdvisory` 在 `publishDLQ` 成功后（`TermWithReason` 之前）无条件触发 `notifyDeadLetter`，命中去重仍返回 `ResultTerm` 且不重复计入 DLQ 指标 |
| 修改 | `pkg/mq/consumer_test.go` | 新增 `TestConsumerDuplicateDLQStillCallsOnDeadLetter`（覆盖 `deadLetter` 与 `onAdvisory` 去重路径）；更新 `TestConsumerMaxDeliveriesAdvisory` 回调计数断言为 `{DLQReasonAdvisory: 2, DLQReasonMaxDeliver: 1}` 同时验证 `ResultDLQ == 1` |
| 修改 | `services/apigw/server/register_revocation_integration_test.go` | 新增 `TestRevocationDuplicateDLQResetsEpoch`，预写同 `Nats-Msg-Id` 死信后发送无效吊销事件，验证 `result="term"`、DLQ 指标为 0、纪元重置计数增长且旧令牌收到 `401 TOKEN_REFRESH_REQUIRED` |
| 修改 | `docs/design/apigw.md` | 在 §9、§12、§18 P-B 记录 `OnDeadLetter` 先于 `Term` 至少调用一次并闭合该崩溃窗口（保留 ADR-0031 进程内存标记残余说明） |
| 修改 | `docs/open-issues.md` | 从 §1.1 移除已解决的吊销事件死信去重跳过回调条目 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- **修复前复现失败**（`AGENTS.md` §2.6）：未修改 `pkg/mq/consumer.go` 时执行 `(cd pkg && go test -v -race -count=1 -run TestConsumerDuplicateDLQStillCallsOnDeadLetter ./mq)`，两个子用例均失败（期望 `map[string]int{"permanent":1}` 与 `map[string]int{"max_deliver_advisory":1}`，实际为 `map[string]int(nil)`）。
- **独立审查**：由未参与实现的审查代理完成第 1 轮独立审查，结论 **APPROVED（0 阻断项）**。独立复核全仓 5 处 `OnDeadLetter` 调用方、确认批量转存经由 `deadLetter`、验证 `TestRevocationDuplicateDLQResetsEpoch` 并行隔离与文档一致性，并独立跑通 `pkg/mq/...`、`services/apigw/...`、`services/connector/internal/{data/nodecontrol,biz/tenants}/...`、`services/rule/internal/service/workflow/...`、`TestRevocationDuplicateDLQResetsEpoch` / `TestRevocationEvents`、`golangci-lint`、`testcheck`、`archcheck`、`make docs-lint`、`make tla SPEC=messaging`（21/21 配置）。
- **集成工作树定向验证**：
  - `(cd pkg && go test -race -count=1 ./mq/...)`：PASS（全部 6 个测试包通过：`pkg/mq` 7.606s、`broadcast` 1.536s、`inbox` 1.166s、`ingest` 8.767s、`outbox` 1.294s、`telemetry` 14.142s）。
  - `(cd services/apigw && go test -v -tags=integration -race -count=1 -run TestRevocationDuplicateDLQResetsEpoch ./server)`：PASS（`TestRevocationDuplicateDLQResetsEpoch` 2.08s，包总耗时 6.894s）。
  - 提交钩子（`gofumpt`、`lint-staged`、`gitleaks`、`change-record`、`tla-staged`、`commit-message`）全部通过。

### 2.4 遗留问题与后续事项

本次属于多修复批次的中间提交，按 `AGENTS.md` §2.4 约定，完整无分片 `make test-integration` 与完整 `make ci` 留待本批次所有修复合入后的最后一轮统一执行。
