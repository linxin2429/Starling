# 0192 设备上线后的首次认证复核分散到整个周期

| 项目 | 内容 |
|---|---|
| 编号 | 0192 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [connector 设计](design/connector.md) 第 6.4 节、ADR-0035、[P2 阶段验收](0184-p2-acceptance.md) 步骤 5 |

## 一、计划

### 1.1 背景与目标

在线会话按 5 分钟 ± 10% 向 device 主动复核。10 万台设备在约 100 秒内上线时，首次复核集中在随后约 160 秒内到期。逐级加压实验中，`ResolveDeviceAuthContext` 达到 862 次/秒，设计稳态为 333 次/秒，device 与 PostgreSQL 合计约多用 1 个逻辑核，并与负载爬升重叠。之后每个周期都会重复，仅靠 ± 10% 的差异缓慢摊开。

目标是让集中上线后的回源保持稳态速率，同时不延长吊销的最迟生效时间。

### 1.2 范围

- 做：上线后的首次复核均匀分布在周期的 10%～110%。
- 不做：不改变后续复核间隔、节点限速、广播触发的立即复核和失败退避。

### 1.3 方案要点

首次复核时刻由连接标识的散列决定，下限由 90% 改为 10%，上限仍为 110%，即不超过 5.5 分钟。各连接的后续间隔不变，因此首次分散后一直保持分散。每个连接只在首个周期可能多复核一次。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | connector 的复核时刻。device 的回源峰值降低 |
| API、数据库、事件契约、配置 | 无 |

### 1.5 风险与回滚

上线后最早 30 秒即可能复核一次，仍受每节点 500 次/秒限制。回滚本提交即可。

### 1.6 验证方式

单元测试核对 2 万个连接的分布与上下限；在 10 万连接下观察回源速率。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0192-connector-first-recheck-spread.md` | 本记录 |
| 修改 | `services/connector/internal/biz/session/review.go` | 新增 `firstReviewAt`，与 `reviewAt` 共用 `reviewWithin` |
| 修改 | `services/connector/internal/biz/session/lifecycle.go` | 上线时使用 `firstReviewAt` |
| 修改 | `services/connector/internal/biz/session/control_test.go` | 新增 `TestReviewSpread` |
| 修改 | `docs/design/connector.md`、`CHANGELOG.md` | 写明首次复核的分布 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

| 检查 | 结果 |
|---|---|
| `TestReviewSpread` | 2 万个连接按 10 段统计，每段与均值相差不超过 20%，全部落在 10%～110% |
| `go test -race ./internal/biz/session`、同包 lint | 通过，0 问题 |
| 10 万连接逐级加压，8000 条/秒时 device 两个副本的 CPU | 修改前合计 0.49 核，修改后 0.32 核（各为一次采样，同轮另有并行度调整） |
| `make ci BASE=feat/p2` | 通过 |

### 2.4 遗留问题与后续事项

无。
