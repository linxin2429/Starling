# 0197 最新值成批写入

| 项目 | 内容 |
|---|---|
| 编号 | 0197 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [吞吐分析与优化](0196-data-plane-throughput-optimization.md) §2.2、[data 设计](design/data.md) §6.4、§10 |

## 一、计划

### 1.1 背景与目标

每秒接入 1 万条时，`data-writer-latest` 只能处理约 6000 条/秒，积压持续增长到 43 万条。它逐条处理，每条占用一次 Valkey 往返；两个副本共 256 个并发处理共用 40 条连接，单条平均 39 毫秒，其中 32 毫秒在等待连接。

目标：在合并结果不变的前提下，使最新值写入跟上每秒 1 万条，并把发布到写入的 P99 控制在 300 毫秒以内。

### 1.2 范围

- 做：`pkg/latest` 的写入、data 的最新值领域层与消费入口改为成批处理，并调整消费者参数。
- 不做：键结构、合并规则、回填流程、熔断参数和读取接口。

### 1.3 方案要点

```mermaid
sequenceDiagram
  autonumber
  participant Q as EVENTS 分区
  participant W as data-writer-latest
  participant V as Valkey
  Q->>W: 最多 128 条或等待 20 毫秒
  W->>W: 逐条解码，无效与模拟消息单独记录结果
  W->>V: 一次流水线提交，每条上报一次合并脚本
  V-->>W: 逐条结果
  W->>Q: 逐条确认、退避、保留或进入死信
```

- 每条上报仍执行一次同样的合并脚本，流水线只减少网络往返和连接占用。同一批内按到达顺序执行，合并结果与逐条处理相同。
- 一条上报失败只影响自己：单个键类型错误按单条退避，属性无法编码进入死信，其余照常确认。
- 熔断仍按不可写的消息数累计。先统计完整批，再决定失败消息是退避还是留在本地。
- Valkey 重启或换主后脚本缓存丢失，只对返回 `NOSCRIPT` 的上报带脚本正文重新提交一次。
- 消费参数：每分区并发 2 批，每批最多 128 条，`MaxAckPending` = 4 ×（256 + 2 × 128）+ 512 = 2560。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | data-writer |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无，只调整已登记消费者的处理方式与 `MaxAckPending` |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

一批共用一次提交，连接中断时整批重试；合并按采样时间比较，重复执行结果相同。回滚代码即可，消费者参数在启动时更新。

### 1.6 验证方式

- 单元测试：批内部分失败、同设备多条、脚本缓存丢失、熔断统计、模拟消息跳过。
- 集成测试：Cluster 模式跨槽位成批写入、写满与只读时的错误分类，data 服务既有的故障与回填用例。
- 用与优化前相同的 10 万连接场景比较处理速率、积压与写入延迟。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `pkg/latest/writer.go`、`latest_test.go`、`latest_integration_test.go` | `Apply` 改为一次流水线提交整批上报并逐条返回结果，只对 `NOSCRIPT` 的上报带脚本正文重提 |
| 修改 | `services/data/internal/biz/latest/queue.go`、`queue_test.go` | 领域接口改为整批，熔断按不可写的上报数累计 |
| 修改 | `services/data/internal/data/valkey/latest.go`、`latest_test.go`、`query_integration_test.go` | 适配成批接口，取值类型无效的上报不提交 |
| 修改 | `services/data/internal/service/ingest.go`、`ingest_test.go` | 最新值改为批处理入口，与其他写入共用结果映射 |
| 修改 | `services/data/server/consumers.go` | 每分区并发 2 批、每批 128 条、等待 20 毫秒、`MaxAckPending` 2560 |
| 修改 | `pkg/mq/consumer.go`、`delivery_time_test.go` | `Delivery.Stream`、`Sequence` 缺少元数据时返回零值，与 `PublishedAt` 一致，批处理入口可以直接做单元测试 |
| 修改 | `services/data/go.mod` | 测试使用 `miniredis`（MIT，`pkg` 与 iam 已在使用） |
| 修改 | `docs/design/data.md`、`docs/design/data-plane.md` | 更新处理方式、消费参数与 `pkg/latest` 接口 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `pkg/latest`、data 的 `biz/latest`、`service`、`data/valkey` 单元测试（`-race`）通过，覆盖批内部分失败、同设备多条、脚本缓存清空、模拟消息跳过与三种失败去向。
- `pkg/latest` 集成测试（Valkey Cluster 跨槽位提交、写满与只读）与 data 的 `server`、`data/valkey` 集成测试通过。
- `make ci BASE=feat/p2` 通过。
- 10 万连接、每秒 1 万条的分机压测：最新值写入由约 6020 条/秒升到约 9300 条/秒，与属性类上报的流入量相同，积压由 48.7 万条降为 0。

### 2.4 遗留问题与后续事项

合并脚本仍占 Valkey 主线程的 59%，拖慢共用该线程的去重与会话读取，由 [0198](0198-latest-merge-fast-path.md) 处理。发布到写入的 P99 在该轮为 420～470 毫秒，高于 300 毫秒的要求，待 0198 完成后复测。
