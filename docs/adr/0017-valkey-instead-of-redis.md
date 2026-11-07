---
status: 已接受
date: 2026-11-07
decision-makers: 仓库所有者 + 架构组
---

# ADR-0017 选用 Valkey 替代 Redis

## 背景与问题

平台需要一个内存键值存储（设计文档 §3、§5.5）来承载：connector 的会话与节点注册、data-writer 写入的最新值、command 的离线指令队列、rule 的规则状态、scheduler 的定时器、限流计数和各类缓存。生产环境需要 Cluster 模式（3 主 3 从），并按服务配置 ACL。

许可证背景：

- Redis 自 7.4 起由 BSD 改为 RSALv2 / SSPLv1 双许可，均不是 OSI 认可的开源许可证。
- Redis 8 增加了 AGPLv3 选项。
- 2024 年，社区在 Linux 基金会下以 BSD-3-Clause 许可证分叉出 Valkey，协议与 Redis 兼容。

AGENTS.md §5 要求警惕 AGPL / SSPL / BSL 许可证。

问题：平台的内存键值存储选用哪个实现？

## 决策驱动因素

- 许可证：宽松的开源许可证。
- 兼容性：RESP 协议、Lua 脚本、Cluster，与 go-redis 等客户端生态兼容。
- 社区与维护：中立基金会治理，主流云厂商支持。
- 性能：满足会话、最新值等高频读写。
- 托管可得：云上有兼容的托管服务。

## 备选方案

- Valkey 8
- Redis 7.4+（RSALv2 / SSPLv1）或 Redis 8（可选 AGPLv3）
- Dragonfly
- KeyDB
- Microsoft Garnet

## 决策结果

选择：「Valkey 8」，因为它是 BSD-3-Clause 许可、由 Linux 基金会治理、与 Redis 协议兼容的直接替代品，可以继续使用 go-redis 生态。

落地约定：

1. **版本与部署**：Valkey 8.x；生产环境 Cluster 3 主 3 从，开发环境单节点。
2. **客户端**：go-redis v9 的 `UniversalClient`（单节点与 Cluster 共用一套代码）；限流使用 redis_rate v10；进程内缓存使用 otter v2。
3. **key 归属与 ACL**（设计文档 §5.5）：

   | key 模式 | 写入方 | 内容 |
   |---|---|---|
   | `iot:sess:*`、`iot:node:*` | connector | 会话、节点 |
   | `iot:dp:*` | data-writer | 最新值，按事件时间做 LWW |
   | `iot:cq:*` | command | 离线指令队列 |
   | `iot:rs:*` | rule | 规则状态 |
   | `iot:sch:*` | scheduler | 定时器 |

   每个服务使用独立的 ACL 用户，只授权自己的 key 模式和必要的命令类别；其他服务通过 `pkg/session`、`pkg/latest` 只读访问。
4. **Cluster 纪律**：
   - 多 key 操作和 Lua 脚本只能作用于同一个 slot 的 key，使用 hash tag（例如 `{deviceId}`）保证同槽。
   - 禁止 `KEYS`、`FLUSHALL` 等危险命令（ACL 中去掉 `@dangerous`）。
   - 临时数据必须设置 TTL。
5. **兼容边界**：只使用 Valkey 8 核心提供的命令与数据结构，不依赖 Redis Stack 模块或 Redis 8 独有的数据类型。
6. **定位**：Valkey 不是事实来源。
   - 最新值可以从 TDengine（`CACHEMODEL 'both'`）重建。
   - 会话在设备重连后重建。
   - 需要持久的数据（例如 scheduler 的定时器）同时落 PostgreSQL。

### 影响

**正面**

- 许可证宽松，满足合规要求；治理中立，不受单一厂商许可证变更影响。
- 与 Redis 协议兼容，go-redis、redis_rate 等生态和团队经验可以直接复用。
- ACL 按 key 模式授权，落实「数据单一归属」原则。

**负面**

- Valkey 与 Redis 的功能会逐步分化，必须用 Valkey 做测试，不能默认 Redis 的新特性可用。
- 部分云厂商把托管服务标为「Redis 兼容」，需要核实底层版本与兼容范围。
- Cluster 的 hash tag 纪律增加了 key 设计的约束。
- 数据在内存中，持久化依赖 AOF / RDB。故障切换时可能丢失少量写入，设计上不能把 Valkey 当作唯一事实来源。

### 确认方式

- 集成测试使用 testcontainers 启动 Valkey（设计文档 §7.8）。
- 部署配置中按服务配置 ACL 用户，并验证越权写入会被拒绝。
- 评审检查：不使用 `KEYS` 等危险命令；多 key 操作带 hash tag；临时数据带 TTL。

## 各方案优缺点

### Valkey 8（选中）

- 优点：BSD-3-Clause、Linux 基金会治理、协议兼容、生态可复用。
- 缺点：与 Redis 新特性逐步分化。

### Redis 7.4+ 或 Redis 8

- 优点：原厂实现，Redis 8 带来新的数据类型与功能。
- 缺点：7.4 起为 RSALv2 / SSPLv1，不是开源许可证；Redis 8 的 AGPLv3 选项属于需要警惕的许可证；而 Valkey 已能直接替代。
- 否决理由：许可证风险，且没有不可替代的收益。

### Dragonfly

- 优点：多线程架构，单机性能高。
- 缺点：BSL 1.1 许可证；部分命令与 Cluster 行为存在兼容差异。
- 否决理由：许可证红线。

### KeyDB

- 优点：多线程 Redis 分支。
- 缺点：被收购后开发明显放缓，维护前景不明。
- 否决理由：不引入维护停滞的组件。

### Microsoft Garnet

- 优点：MIT 许可证，性能高。
- 缺点：基于 .NET 运行时，项目较新，Cluster 与命令兼容性的成熟度仍需观察。
- 否决理由：成熟度不足。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §3、§5.5、§5.6、§5.9、§5.11
- 仓库约定：[AGENTS.md](../../AGENTS.md) §1、§5（依赖管理）
- 规范：[安全规范](../standards/security.md)、[依赖管理规范](../standards/dependency-management.md)
- 相关 ADR：[ADR-0016 规则与告警统一运行时](0016-unified-rule-engine-runtime.md)、[ADR-0007 基于 mochi-mqtt 自研 MQTT 接入网关](0007-mqtt-gateway-on-mochi-mqtt.md)、[ADR-0008 存储提交点与幂等](0008-storage-commit-points-and-idempotency.md)
- 改动记录：[0001 仓库初始化](../0001-bootstrap-repo-and-standards.md)
