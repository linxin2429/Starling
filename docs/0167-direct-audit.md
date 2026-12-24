# 0167 非事务操作的同步审计

| 项目 | 内容 |
|---|---|
| 编号 | 0167 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[连接器设计](design/connector.md) C9、[处理器设计](design/processor.md) PR-6、ADR-0043、0131 |

## 一、计划

### 1.1 背景与目标

踢线与脚本熔断人工干预没有业务数据库事务。两个服务需要沿用相同的审计校验、脱敏与 CloudEvents 元数据，并确认审计写入 AUDIT 流。

### 1.2 范围

在 `pkg/audit` 提供独立同步发布入口及测试。保留已有的事务 outbox 接口，不改动业务操作顺序和存储。

### 1.3 方案要点

抽取两个构造器共用的记录构建逻辑，禁止为非事务场景伪造存储依赖。调用 `mq.Publisher` 等待 PubAck，以包装错误向调用方返回构建、取消或发布异常。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | connector、processor |
| API / proto | 仅新增 Go 库入口 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 复用 AuditRecord 与 AUDIT 流 |
| 配置 / 部署 | 0150 单独授予各自审计主题的发布权限 |

### 1.5 风险与回滚

消息超时后写入状态可能未知，不在库中自动构造另一条审计重试。回滚前先移除调用方对新入口的引用。

### 1.6 验证方式

覆盖构造参数、失败结果校验、真实 JetStream 消息、发布错误与既有事务路径回归。提交前执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0167-direct-audit.md` | 本记录 |
| 新增 | `pkg/audit/direct.go`、`pkg/audit/direct_test.go` | 新增同步发布入口并验证 JetStream 确认、取消和敏感信息处理 |
| 修改 | `pkg/audit/audit.go` | 两种写入方式共用记录构造、来源、ID、租户和时间 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

在 `pkg` 以 `GOWORK=off` 运行 `golangci-lint run --allow-parallel-runners ./audit` 无告警。`go test -race -shuffle=on -count=5 -cover ./audit` 和 `go test -race -tags integration -count=1 -cover ./audit` 均通过，覆盖率均为 97.9%。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

由 0155、0156 分别接入踢线与人工干预流程。
