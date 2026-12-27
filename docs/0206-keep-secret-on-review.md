# 0206 主动复核保留口令设备的认证缓存

| 项目 | 内容 |
|---|---|
| 编号 | 0206 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [ADR-0035](adr/0035-device-auth-context-distribution-and-revocation.md) 约定 3、4，[connector 设计](design/connector.md) 第 6.4、12、13 节，[P2 阶段验收](0184-p2-acceptance.md) 步骤 8 |

## 一、计划

### 1.1 背景与目标

ADR-0035 约定：认证上下文在 connector 内缓存 5 分钟，在线会话的主动复核在到期时回源刷新；connector 设计第 13 节据此规定，device 不可用时「缓存命中的设备照常上线」。

排查 `p2-reconnect-storm` 时发现，口令设备的缓存并没有随复核保留：

- 主动复核对所有会话都以「不含密钥」方式读取，`pkg/deviceclient` 用这份结果替换原条目，缓存中的密钥随之丢失。
- 首次复核分布在上线后的 0.5～5.5 分钟，因此口令设备在线超过 5.5 分钟后，断线重连到同一节点也必须回源。
- device 不可用时，这些设备断线后无法重新上线，与设计的降级行为不符。

该缺陷不是 `p2-reconnect-storm` 未达到负载的原因：模拟器每次重连都换到另一个节点，新节点本来就没有缓存。

目标：口令设备在线期间，认证缓存始终可用于重连。

### 1.2 范围

- 做：主动复核按会话的认证方式读取。口令会话读取完整的认证上下文，证书会话仍不取密钥。
- 不做：调整缓存时长、复核间隔、回源名额与连接池大小；改变 `pkg/deviceclient` 的替换规则。

### 1.3 方案要点

```mermaid
sequenceDiagram
    participant H as connector 会话
    participant C as 认证缓存
    participant D as device
    H->>C: 主动复核（口令会话取完整上下文）
    C->>D: ResolveDeviceAuthContext
    D-->>C: 上下文与密钥
    C->>C: 替换条目并重新计算到期时间
    C-->>H: 核对禁用、凭证版本与设备 ID
    Note over H,C: 设备断线后重连
    H->>C: 认证
    C-->>H: 命中，不回源
```

- device 的应答始终包含密钥，两种读取方式的回源次数与开销相同，复核频率不变。
- 复核只使用身份与版本，读取到的密钥副本在返回前清零。
- 缓存到期与复核间隔都是 5 分钟 ± 10%，到期早于复核的短暂空档按两者均匀分布推算约占 3%，这部分重连照常回源。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | connector |
| API / 数据库 / 事件契约 / 配置 | 无 |
| 安全 | 在线口令设备的密钥在内存中持续保留，与 ADR-0035 约定 3 的缓存时长一致；设备离线后最多保留一个缓存周期。吊销仍由水位与复核保证 |

### 1.5 风险与回滚

每台在线口令设备的缓存条目多保留一个 32 字节的密钥，5 万台约 2 MB。回滚镜像即可。

### 1.6 验证方式

- 单元测试：口令会话复核后，缓存仍可用于口令认证；证书会话复核不取密钥。
- `make ci`；connector 集成测试。

## 二、实际改动

### 2.1 变更文件清单

**修改**

- `services/connector/internal/biz/session/review.go`：主动复核对口令会话读取完整的认证上下文，对证书会话仍不取密钥；读取到的密钥副本在返回前清零。
- `services/connector/internal/biz/session/control_test.go`、`fixture_test.go`：新增 `TestReviewKeepsCachedSecret`。
- `docs/design/connector.md` 第 6.4 节：说明两种会话的复核读取方式。

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `TestReviewKeepsCachedSecret` 在修复前失败，修复后通过（`-race`）。
- `make ci` 通过，变更行覆盖率 100%。
- connector 集成测试通过。

### 2.4 遗留问题与后续事项

无。
