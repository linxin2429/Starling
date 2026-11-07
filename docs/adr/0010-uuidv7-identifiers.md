---
status: 已接受
date: 2026-11-07
decision-makers: 仓库所有者 + 架构组
---

# ADR-0010 UUIDv7 标识符

## 背景与问题

平台需要为大量实体和消息生成标识：

- 19 个服务中的业务实体：租户、用户、产品、设备、证书、Job、告警等。
- connector 为每条上行消息生成的 mid：峰值 10 万/秒，同时作为全链路幂等键（ADR-0008）。
- TDengine 子表名需要嵌入设备 ID（设计文档 §5.5）。

这些 ID 要满足以下要求：多个服务、多个副本可以各自生成而无需协调；会出现在北向 API 中，不能被枚举；PostgreSQL 的 B-tree 索引要有良好的局部性；大致按时间有序，方便排查和游标分页。PostgreSQL 17 没有内置的 UUIDv7 生成函数（PostgreSQL 18 才提供），因此 ID 需要在应用中生成。

问题：平台统一使用什么样的标识符？

## 决策驱动因素

- 去中心化生成：不依赖中心分配器，也不需要分配 worker ID。
- 索引友好：大致按时间递增，减少 B-tree 页分裂。
- 不可枚举：对外暴露时不泄露数量、不可遍历。
- 标准类型：PostgreSQL 的 `uuid` 类型，proto 与 JSON 中的字符串，各语言都有现成实现。
- 长度可接受：能放进 TDengine 子表名。
- 实现成熟：Go 库维护活跃。

## 备选方案

- UUIDv7（RFC 9562），使用 google/uuid
- 数据库自增 bigint
- UUIDv4
- Snowflake 类 64 位 ID
- ULID

## 决策结果

选择：「UUIDv7（RFC 9562），使用 google/uuid」，因为它是标准 UUID，可以去中心化生成，带毫秒时间前缀从而对索引友好，并且不可枚举。

落地约定：

1. 所有实体主键和 mid 都使用 UUIDv7，由 `pkg/idgen`（封装 google/uuid 的 `NewV7`）在应用中生成，不使用数据库默认值。
2. PostgreSQL 列类型为 `uuid`；proto 中为 `string`，并用 protovalidate 声明 UUID 格式校验；JSON 中为小写标准格式字符串（8-4-4-4-12）。
3. TDengine 子表名使用去掉连字符的 32 位十六进制紧凑形式，即 `{前缀}_{32 位十六进制}`，由 `pkg/idgen` 提供转换。
4. 对外业务键与内部 ID 分开：`productKey` 全局唯一，`deviceName` 在产品内唯一；它们用于设备认证与人工识别，不作为主键。
5. 测试中注入确定性的 ID 生成器（与 `pkg/clock` 的 fake 时钟配合使用）。
6. 排序语义：UUIDv7 只能近似反映创建顺序，同一毫秒内的顺序由实现决定。业务排序以 `created_at` 或事件时间为准；不得从 ID 中解析时间来实现业务逻辑（排查问题时可以）。
7. ID 不是秘密：任何按 ID 访问的接口都必须做对象级权限（BOLA）校验，不能把 ID 当作访问凭证。

### 影响

**正面**

- 任何服务、任何副本都可以独立生成 ID，没有单点，也不需要协调。
- 索引局部性明显优于 UUIDv4，插入主要追加在索引尾部。
- 不可枚举，降低遍历类攻击风险。
- 带时间前缀，日志排查与游标分页更方便。

**负面**

- 16 字节，比 bigint 大一倍，索引更大；JSON 与日志中是 36 个字符。
- 暴露毫秒级创建时间；需要隐藏创建时间的场景要另行设计。
- 同一毫秒内的单调性依赖实现，不能依赖 ID 做严格排序。
- 只接受数字 ID 的外部系统需要做映射。

### 确认方式

- `pkg/idgen` 单元测试：版本位为 7、变体符合 RFC 9562、紧凑形式可以无损往返转换。
- 数据库评审：每张表的主键为 `id uuid`（见 [PostgreSQL 规范](../standards/database-postgresql.md) 的必备列）。
- API 评审：资源 ID 字段带 UUID 校验规则。

## 各方案优缺点

### UUIDv7（选中）

- 优点：标准、去中心化、索引友好、不可枚举、生态完整。
- 缺点：16 字节；暴露创建时间。

### 数据库自增 bigint

- 优点：短小、严格有序。
- 缺点：可枚举，对外暴露时有 BOLA 与数据量泄露风险；依赖数据库分配，多库、多副本场景需要协调；mid 每秒 10 万次的生成量也不适合走数据库。
- 否决理由：不满足去中心化与不可枚举要求。

### UUIDv4

- 优点：标准，完全随机。
- 缺点：随机插入导致 B-tree 页分裂和缓存命中率下降；没有时间信息，排查不便。
- 否决理由：索引性能差。

### Snowflake 类 64 位 ID

- 优点：8 字节，按时间有序。
- 缺点：需要分配并管理 worker ID，容器动态扩缩时容易冲突；依赖时钟单调，时钟回拨要特殊处理；不是标准类型；数值近似连续，可推测。
- 否决理由：协调成本与可推测性。

### ULID

- 优点：按时间排序，字符串紧凑（Crockford Base32）。
- 缺点：不是 RFC 标准；与 PostgreSQL `uuid` 类型需要转换，两种表示并存容易混乱。RFC 9562 发布后，UUIDv7 提供了同等能力。
- 否决理由：UUIDv7 已覆盖其优点，并且是标准。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §5.1、§5.2、§5.5
- 规范：[PostgreSQL 规范](../standards/database-postgresql.md)、[TDengine 规范](../standards/database-tdengine.md)、[API 设计规范](../standards/api-design.md)、[Go 编码规范](../standards/go-coding.md)
- 相关 ADR：[ADR-0008 存储提交点与幂等](0008-storage-commit-points-and-idempotency.md)、[ADR-0006 PostgreSQL 按服务分库并启用 RLS](0006-postgresql-per-service-with-rls.md)、[ADR-0005 TDengine 作为时序存储](0005-tdengine-time-series-storage.md)
- 改动记录：[0001 仓库初始化](../0001-bootstrap-repo-and-standards.md)
- 标准：[RFC 9562 UUID](https://www.rfc-editor.org/rfc/rfc9562)
