# 0214 processor 批量处理到期的离线防抖

| 项目 | 内容 |
|---|---|
| 编号 | 0214 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [processor 设计](design/processor.md) 第 10、12 节，[P2 数据面共享契约](design/data-plane.md) §5.2、§6.4，[P2 阶段验收](0184-p2-acceptance.md) 步骤 6 |

## 一、计划

### 1.1 背景与目标

`p2-reconnect-storm-01a2b033d1d97ec4b69a2bce1cb41689` 中，状态事件平均到达 1583 条/秒，要求不低于 3000 条/秒。按消费者查看积压，瓶颈在 `processor-timer`：

| 时刻（相对开始断开） | `processor-timer` 待投递 | 平均处理耗时 |
|---|---:|---:|
| 平时 | 0 | 约 4 ms |
| 约 10 秒 | 20,080 | — |
| 约 25 秒 | 42,457 | 90 ms |
| 约 40 秒 | 65,218 | 97 ms |
| 约 55 秒 | 85,018 | 100 ms |

`processor-timer` 逐条处理，2 个副本合计并发 16。每条读一次会话、发布一条事件并等待三副本确认。整机繁忙时每条升到约 90 ms，处理能力只有约 170 条/秒，而到期约 1650 条/秒，OFFLINE 事件因此停在 TIMERS 中，风暴结束后才补出。

目标：处理能力不受单条往返时间限制，能承受共享契约第 13.1 节的 1700 条/秒。

### 1.2 范围

- 做：`processor-timer` 改用 `pkg/mq` 的批量处理，一批到期通知一次读取会话、一起发布。
- 不做：改变到期判定、降级、熔断暂停与死信规则；改变 `processor-uplink` 与 `processor-script-{pool}`。

### 1.3 方案要点

```mermaid
sequenceDiagram
    participant Q as TIMERS
    participant S as processor-timer
    participant V as Valkey
    participant E as EVENTS
    Q->>S: 至多 64 条，凑批至多 20 ms
    S->>S: 逐条解码与校验，非法的单独进死信
    S->>V: 一次流水线读取全部会话
    S->>E: 一起发布 OFFLINE，逐条等待确认
    S-->>Q: 逐条结果
```

- 会话读取与事件发布的端口本来就按批提供，业务规则不变。单条会话数据损坏、单条发布失败只影响该条。
- **参数**：`MaxBatch` 64、`MaxWait` 20 ms、每副本 4 批并发；`MaxAckPending` 由 1000 改为 1600，不小于 4 个副本 ×（`BatchSize` 64 + 4 × 64）= 1280，余量供单条重试。每批 200 ms 时 2 个副本约 2560 条/秒。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | processor。离线事件最多晚 20 ms |
| 部署 | `processor-timer` 的 `MaxAckPending` 在服务启动时更新 |
| API / 数据库 / 事件契约 / 配置 | 无 |

### 1.5 风险与回滚

- Valkey 读取失败时整批降级为直接产出 OFFLINE，与逐条处理的降级结果相同；设备服务按 epoch 合并，不会覆盖新会话。
- 回滚镜像即可，新旧版本可以同时消费。

### 1.6 验证方式

- 单元测试：同一批中成功、已重连、非法、发布失败与 panic 的结果互不影响。
- processor 集成测试；`make ci`；重跑 `p2-reconnect-storm`。

## 二、实际改动

### 2.1 变更文件清单

**修改**

- `services/processor/internal/biz/status.go`：`Fire` 接收一批到期通知，返回逐条结果。
- `services/processor/internal/service/consumer.go`：`processor-timer` 改用批量 Handler 与新的消费参数。
- `services/processor/internal/biz/status_test.go`、`internal/service/consumer_test.go`：新增 `TestDebounceFireBatch`、`TestTimerBatch`。
- 文档：`docs/design/processor.md` 第 10、11、12 节，`docs/design/data-plane.md` §6.4。

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `TestDebounceFireBatch`、`TestTimerBatch` 覆盖批量判定、单条会话损坏、单条发布失败与非法消息，全部通过。
- `make ci` 通过；processor 集成测试 `go test -tags integration -race -count=1 ./...` 通过。
- `p2-reconnect-storm` 与其他修复一起重跑，结果记录在 [P2 阶段验收](0184-p2-acceptance.md) 步骤 6。

### 2.4 遗留问题与后续事项

无。
