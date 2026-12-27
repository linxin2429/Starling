# 0210 device 批量写入连接状态

| 项目 | 内容 |
|---|---|
| 编号 | 0210 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md) D5、D26、第 6.6、10、12 节（D-N-16），[P2 阶段验收](0184-p2-acceptance.md) 步骤 6 |

## 一、计划

### 1.1 背景与目标

重连尖峰时每台设备各产生一条 OFFLINE 与一条 ONLINE，共约 3400 条/秒。`device-status` 逐条处理，每条一个事务，事务内有 2～3 条语句和一次提交。

`p2-reconnect-storm` 两轮单机运行的按秒采样表明，尖峰时整机 CPU 用满，平均有 47 个 PostgreSQL 进程等待 CPU。建连阶段扣除上一场景遗留的脚本处理后，每秒 1000 台设备上线约占用 10 个核：

| 组件 | 占用（核） |
|---|---:|
| 业务服务（接入节点 1.5、device 1.1、scheduler 0.5、processor 0.4 等） | 4.3 |
| NATS 三节点 | 3.8 |
| PostgreSQL | 1.2 |
| 其他（模拟器、Valkey、TDengine、观测） | 约 2 |

device 每个副本限额 1 核，尖峰时还要承担 1700 次/秒的认证上下文查询。逐条事务的提交、往返与进程切换是 device 与 PostgreSQL 开销的主要来源。device 设计第 12 节已规定改为批量写入的方式。

目标：状态写入的事务数不随状态事件数线性增长，合并结果与逐条处理完全相同。

### 1.2 范围

- 做：`device-status` 改用 `pkg/mq` 的批量处理；仓储改为按批锁定、合并与写激活时间。
- 不做：改变合并规则、激活时间规则、指标名称与标签、DLQ 处置；调整其他消费者。

### 1.3 方案要点

```mermaid
sequenceDiagram
    participant Q as pkg/mq（每分区）
    participant S as StatusConsumer
    participant U as ConnectivityUsecase
    participant P as PostgreSQL
    Q->>S: 至多 100 条，凑批至多 100 ms
    S->>S: 逐条解码与校验，非法的单独返回永久错误
    loop 每个租户
        S->>U: 同一租户的事件
        U->>U: 按设备合并：状态取胜者，激活时间取最早
        U->>P: 一个事务：锁定设备行、合并写入、需要时写激活时间
        P-->>U: 存在的设备、生效的设备
    end
    S-->>Q: 逐条结果
```

- **合并**：同一批内同一设备只写一次，取 `(epoch, 状态秩)` 最大的事件；激活时间取该设备全部事件中最早的时间。
- **加锁顺序**：设备行与连接状态行都按设备 ID 升序锁定，两批包含相同设备时不会死锁。
- **租户隔离**：每个租户一个事务，一个租户写入失败不影响同批的其他租户。
- **结果计数**：按到达顺序判断。到达时能取代同批前面事件的，与该设备最终写入的结果相同（`applied` 或 `stale`）；不能取代的计为 `stale`；设备不存在计为 `ignored`。与逐条处理的含义一致，`IotDeviceStatusStaleSpike` 不受影响。
- **消费参数**：`MaxBatch` 100、`MaxWait` 100 ms；每分区并发批数保持 2；`MaxAckPending` 由 512 改为 1500，不小于 4 个副本 ×（`BatchSize` 100 + 2 × 100）= 1200，余量用于退避重投。device 设计原定凑批 20 ms，尖峰时 2 个副本各在每个分区收到约 210 条/秒，每批只有约 5 条；100 ms 凑成约 20 条，CPU 再降约三分之二（实测见 §2.3）。状态可见时刻没有时延要求，变化时间取自事件。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | device。状态写入最多延后 100 ms |
| 数据库 | 表结构不变，状态写入改为数组参数的批量语句 |
| 部署 | `device-status` 各 durable 的 `MaxAckPending` 在服务启动时更新 |
| API / 事件契约 / 配置 | 无 |

### 1.5 风险与回滚

- 一个事务涉及更多行，持锁时间变长：删除设备的操作最多等待一批的写入时间。
- 数据库错误使同租户的整批重投，合并写入幂等，重投不改变结果。
- 回滚镜像即可，新旧版本可以同时消费。

### 1.6 验证方式

- 单元测试：任意到达顺序与分批方式的最终状态、激活时间与逐条处理相同；非法事件与其他租户的失败互不影响。
- 集成测试：真实数据库上的合并矩阵、并发乱序、跨租户、与删除设备的串行化、数据库停机后恢复。
- 容量对比：同一数据库上逐条与批量的吞吐。
- `make ci`；重跑 `p2-reconnect-storm`。

## 二、实际改动

### 2.1 变更文件清单

**修改**

- `services/device/internal/biz/connectivity_ports.go`、`connectivity.go`：仓储接口改为按租户批量锁定设备、合并连接状态、写激活时间；用例按设备合并一批事件，逐条返回结果。`mock/mock_connectivity.go` 重新生成。
- `services/device/internal/data/connectivity.go`：三条语句改为数组参数，按设备 ID 升序锁定与写入。
- `services/device/internal/service/consumer_status.go`：`HandleBatch` 逐条解码与校验，按租户分组调用用例。
- `services/device/server/register_consumers.go`：`device-status` 改用批量 Handler 与新的消费参数。
- `services/device/conf/conf.go`：并发常量的注释说明单位为批。
- 测试：`connectivity_test.go`（biz、data）、`consumer_status_test.go`、`connectivity_integration_test.go`、`register_consumers_integration_test.go`。
- 文档：`docs/design/device.md`（D5、D26、第 6.6、10、12、15、17 节、D-N-16）、`docs/design/data-plane.md` §6.4、`docs/architecture/platform-design.md` §5.6、`docs/ops/runbooks/device/iot-device-status-consumer-lag-high.md`。

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- 单元测试：`TestConnectivityBatchEquivalence` 用 300 组随机事件比较批量与逐条处理的最终状态、激活时间；`TestStatusConsumerIsolation` 覆盖非法事件与一个租户失败时同批其他事件的结果。
- 集成测试（真实 PostgreSQL、NATS，`-race`）：合并矩阵、并发乱序、激活时间、跨租户、与删除设备的串行化沿用原有断言；新增 `TestConnectivityConcurrentBatches`，8 批以不同顺序包含相同设备并发写入，无死锁且结果确定。
- CPU 开销对比（真实仓储与用例，1 万台设备各上线、离线一次，合计并发 16；两轮，测试时本机另有其他负载，取值为两轮的范围）：

| 每批条数 | 吞吐（条/秒） | PostgreSQL 每条 | device 每条 | 3400 条/秒合计 |
|---:|---|---|---|---|
| 1 | 1600～2100 | 0.68～1.80 ms | 0.76～0.81 ms | 4.9～8.9 核 |
| 5 | 8100～9900 | 0.20～0.38 ms | 0.16 ms | 1.2～1.9 核 |
| 20 | 2.4 万～3.3 万 | 0.07～0.15 ms | 0.05～0.06 ms | 0.4～0.7 核 |
| 100 | 7.5 万～10.9 万 | 0.03～0.06 ms | 0.02 ms | 0.2～0.3 核 |

- `make ci` 通过；device 全部集成测试（含数据库停机后恢复）通过。
- 重跑 `p2-reconnect-storm`（`p2-reconnect-storm-01a2b033d1d97ec4b69a2bce1cb41689`）：`device-status` 各分区的待投递在风暴期间不超过 39 条。该场景因上游的定时器处理仍未通过，见 [P2 阶段验收](0184-p2-acceptance.md)。

### 2.4 遗留问题与后续事项

`p2-reconnect-storm` 通过后，回填 device 设计第 12 节的判定数据。
