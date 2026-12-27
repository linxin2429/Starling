# 0216 NATS 服务端挂起时限制写套接字的等待时间

| 项目 | 内容 |
|---|---|
| 编号 | 0216 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [ADR-0020](adr/0020-mochi-jetstream-puback-verification.md) 约定 2，[connector 设计](design/connector.md) 第 7.2、13 节，[NATS 规范](standards/messaging-nats.md) MQ-54、MQ-55，[P2 阶段验收](0184-p2-acceptance.md) 步骤 9 |

## 一、计划

### 1.1 背景与目标

接入专项 `TestInflightAndQoS0` 暂停三个 NATS 节点 30 秒，要求 QoS1 上行都得到失败确认（0x83）。提交时限为 5 秒，但有设备等待 15 秒仍没有收到确认。

NATS 主机挂起时 TCP 连接不会断开。接入节点对在途的 2048 条上行每 1.1 秒重试一次，数秒内写满内核发送缓冲。之后：

1. `nats.go` 写套接字时持有连接锁，默认写超时为 1 分钟。
2. 同一进程的全部发布、确认都等待这把锁，心跳也无法发出，不能及时发现连接失效。
3. 接入节点的重试循环停在发布调用中，不再检查提交时限，设备得不到确认。

全部使用 `pkg/mq` 的服务都受影响。

目标：服务端挂起时，发布在数秒内返回，并切换到其他节点。

### 1.2 范围

- 做：`pkg/mq` 的连接设置写超时，超时后放弃连接并重连。
- 不做：修改接入节点的提交时限与重试；修改心跳参数。

### 1.3 方案要点

```mermaid
sequenceDiagram
    participant S as 服务
    participant C as nats.go 连接
    participant A as 挂起的节点
    participant B as 其他节点
    S->>C: 发布
    C->>A: 写套接字（缓冲已满，等待）
    Note over C,A: 2 秒没有进展
    C--xA: 放弃连接
    S->>C: 发布（写入重连缓冲，立即返回）
    C->>B: 重连，发送缓冲中的消息
    B-->>S: PubAck
```

- 写超时取 2 秒，作为 `pkg/mq` 的常量，限制一次写入的总时间。平时一次写入约 32 KiB，只有内核发送缓冲已满且服务端几乎停止读取时才会超时。
- 开启 `ReconnectOnFlusherError`，后台刷新遇到写超时同样重连。
- 重连期间的发布写入 `nats.go` 的 8 MiB 重连缓冲，写满后立即返回错误，不等待。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 全部使用 `pkg/mq` 的服务 |
| 事件契约 | 不变。重连前后重复发送的消息由 `Nats-Msg-Id` 去重 |
| API / 数据库 / 配置 / 部署 | 无 |

### 1.5 风险与回滚

- NATS 节点停顿超过 2 秒且发送缓冲写满时会断开重连，订阅与消费者由 `nats.go` 自动恢复。
- 重连后一次写出最多 8 MiB 的重连缓冲，要求到 NATS 的带宽不低于 32 Mbit/s；服务与 NATS 在同一内网，满足该条件。
- 回滚本提交即可。

### 1.6 验证方式

- 单元测试：代理停止转发但不断开连接，连续发布超过套接字缓冲的数据，核对单次发布的耗时与重连后的发布；修改前失败。
- `make ci`；重跑 `TestInflightAndQoS0`。

## 二、实际改动

### 2.1 变更文件清单

**修改**

- `pkg/mq/conn.go`：写超时 2 秒，超时后重连。
- `pkg/testutil/mqtest/mqtest.go`：代理增加 `Hang`，使现有连接停止转发但不断开。
- `pkg/mq/conn_test.go`：新增 `TestPublishDuringServerHang`。
- `docs/standards/messaging-nats.md` MQ-55：写明写超时。

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `TestPublishDuringServerHang` 在修改前单次发布阻塞 60 秒而失败，修改后以 `-race -count=5` 通过，每次约 2.4 秒。
- `make ci` 通过。
- `TestInflightAndQoS0` 与其他修复一起重跑，结果记录在 [P2 阶段验收](0184-p2-acceptance.md) 步骤 9。

### 2.4 遗留问题与后续事项

无。
