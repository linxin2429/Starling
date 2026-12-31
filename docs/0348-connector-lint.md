# 0348 修复主干的静态检查失败

| 项目 | 内容 |
|---|---|
| 编号 | 0348 |
| 日期 | 2026-12-31 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [0342](0342-connector-200k.md)、[0345](0345-nats-cpu.md)、[0346](0346-telemetry-log.md) |

## 一、计划

### 1.1 背景与目标

`main` 的 `make lint-go` 报告 `services/connector/internal/biz/session/table.go:98` 的 `ifElseChain`。该写法由 `a0bf94d4` 引入，0342 按使用者指定的范围没有运行 `make ci`。0345 和 0346 都登记了这项失败，没有修复。GitHub 上 `8c00f834` 的 lint 作业因同一处失败，后续的 Helm、契约破坏性检查和变更行覆盖率都没有执行。

目标是恢复主干的静态检查，使后面的检查能够执行。

### 1.2 范围

- 做：把 `index` 的条件分支改为 `switch`，行为不变。
- 不做：会话索引的其他修改。规则和检查的改进见后续记录。

### 1.3 方案要点

三个分支依次判断加入、移除当前连接、移除其他连接，改写后判断顺序不变。没有新的状态转换，不需要 TLA+ 模型。

### 1.4 影响面

仅影响 connector 的代码写法。接口、数据库、事件、配置和部署无变化。

### 1.5 风险与回滚

分支顺序写错会使索引残留或误删连接。由会话包现有测试覆盖，可独立撤回。

### 1.6 验证方式

修改前后分别对该包运行 golangci-lint，运行 `make test-focus`，合入前运行完整 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `services/connector/internal/biz/session/table.go` | `index` 改用 `switch`，判断顺序不变 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- 修改前，在 `0bc42903` 上用仓库配置对该包运行 golangci-lint 2.16.0，报告 `table.go:98:2: ifElseChain`，与 GitHub 上 `8c00f834` 的注解一致。修改后 0 项问题。
- `make test-focus PACKAGES=services/connector/internal/biz/session` 通过。
- 0348 至 0350 一并交付，完整 `make ci` 在合入前对最终版本执行一次，结果归入 0350。

### 2.4 遗留问题与后续事项

GitHub 上 `dc04ae9c` 的 lint 作业也失败，早于 `a0bf94d4`，注解只有退出码 2。日志下载失败，原因未查明。之后的 `8c00f834` 只报告本次修复的一处。
