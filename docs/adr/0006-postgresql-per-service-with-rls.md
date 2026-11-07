---
status: 已接受
date: 2026-11-07
decision-makers: 仓库所有者 + 架构组
---

# ADR-0006 PostgreSQL 按服务分库并启用 RLS

## 背景与问题

除时序数据外，各服务都有自己的元数据和可变状态：租户与用户（iam）、产品与物模型（product）、设备（device）、证书（pki）、指令与 Job（command）、定时器（scheduler）、规则（rule）、告警（alarm）、通知（notify）、升级包（ota）、资产（asset）、边缘（edge）、视频（video）等。平台是多租户 SaaS，设计文档 §1 的架构原则要求：

- **数据单一归属**：每张表只有一个写入方（原则 2）。
- **零信任**：每个服务自行鉴权，数据库开启 RLS 兜底（原则 6）。

此外，审计 / 登录日志、通知记录、告警流水等高频流水表需要按月分区并按期清理（设计文档 §5.5）。

问题：关系型数据如何在服务与租户之间组织，才能保证数据归属清晰、租户隔离有数据库层兜底，并且能在线演进 schema？

## 决策驱动因素

- 数据归属：一个服务独占自己的表，其他服务只能通过 API 或事件获取数据。
- 租户隔离纵深防御：即使应用代码漏写租户条件（BOLA / IDOR 类缺陷），数据库也不返回其他租户的数据。
- 在线演进：迁移只前滚、兼容 N-1 版本，建索引不锁表。
- 连接管理：19 个服务、多副本，连接数需要池化。
- 功能：jsonb、分区表、部分索引、RLS、事务性 DDL。
- 许可证与生态：PostgreSQL License，云上托管与 K8s Operator（CloudNativePG）成熟。

## 备选方案

- PostgreSQL 17，按服务分库，共享表结构的多租户 + RLS
- 所有服务共用一个数据库
- 每个租户一个 schema 或一个数据库
- MySQL 8
- 分布式 SQL（CockroachDB、YugabyteDB）

## 决策结果

选择：「PostgreSQL 17，按服务分库，共享表结构的多租户 + RLS」，因为它让数据归属在数据库层面清晰可见，RLS 提供不依赖应用代码的租户隔离兜底，PostgreSQL 的分区、部分索引和事务性 DDL 也能支撑在线演进。

落地约定（详见 [PostgreSQL 规范](../standards/database-postgresql.md)）：

1. **按服务分库**：每个服务使用独立的 database 和独立账号，禁止跨服务访问对方的库；需要别的服务的数据时，走 gRPC 或事件，并在本地维护读模型。
2. **账号分离**：
   - 迁移账号是表的 owner，只用于执行 goose 迁移。
   - 应用账号只有 DML 权限，**不是表 owner**。
   - 两者都**没有 BYPASSRLS**。
   - 确需跨租户的平台任务（巡检、回填、计量汇总、租户注销清理）使用单独的平台账号，只能执行设计文档中登记过的任务，并记录审计。
   - 账号命名与权限矩阵见 [PostgreSQL 规范](../standards/database-postgresql.md)。
3. **RLS**：
   - 所有带 `tenant_id` 的表同时执行 `ENABLE` 与 `FORCE ROW LEVEL SECURITY`。`FORCE` 让表 owner 同样受策略约束。
   - 策略形如 `tenant_id = current_setting('app.tenant_id')::uuid`，不带 `missing_ok` 参数。未设置租户上下文时查询直接报错，即 fail closed。
   - `pkg/db` 在事务内执行 `SELECT set_config('app.tenant_id', $1, true)` 设置租户：第三个参数 `true` 的作用等同 `SET LOCAL`，并且可以绑定参数。租户取自 context 中的认证主体。
4. **禁止物理外键和级联**：由应用层保证一致性，另有巡检任务兜底。原因如下：
   - 跨服务的表本来就不在同一个库，外键无从谈起。
   - 服务内的外键与级联会带来隐式写放大和锁竞争。
   - 外键会阻碍分区表、在线迁移和租户注销 saga 中的大批量删除。
5. **迁移**：goose v3（advisory lock），文件名 `YYYYMMDDHHMMSS_desc.sql`；生产只前滚，按 expand / contract 兼容 N-1 版本；建索引用 `CONCURRENTLY`；squawk 检查迁移脚本，sqlc vet 检查查询；迁移由服务的 `migrate` 子命令执行，生产环境通过 K8s Job（Helm hook）触发。
6. **连接池**：PgBouncer ≥ 1.21，使用事务池模式（1.21 起支持协议级预处理语句）。事务池模式下禁止依赖会话状态：
   - 租户上下文只能用 `SET LOCAL` 或 `set_config(..., true)`。
   - goose 的会话级 advisory lock 必须直连 PostgreSQL 主库，不经过事务池。
7. **高可用**：CloudNativePG 1 主 2 从，WAL 归档到 S3，支持 PITR。
8. **分区**：审计 / 登录日志、通知记录、告警流水等按月分区，由自研 partman 预建分区、按期删除。

### 影响

**正面**

- 数据归属一目了然，一个服务的 schema 演进不影响其他服务。
- RLS 为租户隔离提供数据库层兜底，应用层漏写条件也不会越权读到其他租户的数据。
- 未设置租户上下文时查询直接报错（fail closed），问题在开发和测试阶段就会暴露。
- 单个服务可以按需迁移到独立集群，不影响其他服务。

**负面**

- 不能跨服务 JOIN，需要通过 API、事件和本地读模型解决。
- RLS 有少量性能开销，需要以 `tenant_id` 打头建立复合索引。
- 忘记设置租户上下文会导致查询报错；跨租户的平台任务必须走单独的平台账号。缓解：`pkg/db` 统一封装事务入口，并在测试中覆盖。
- 没有物理外键，可能出现孤儿数据。缓解：应用层校验 + 巡检任务。
- 库多、账号多，需要统一的初始化与凭据管理（`iotctl`、ExternalSecrets）。

### 确认方式

- 集成测试（testcontainers 启动真实 PostgreSQL）验证 RLS：未设置租户时查询报错，跨租户读写被拒绝。
- CI 中 squawk 检查迁移、sqlc vet 检查查询（设计文档 §7.8）。
- 安全测试覆盖「租户隔离（含 RLS 兜底）」（设计文档 §11）。

## 各方案优缺点

### PostgreSQL 17 + 按服务分库 + RLS（选中）

- 优点：归属清晰、隔离有兜底、功能完备、生态成熟。
- 缺点：无跨服务 JOIN；需要严格的事务与租户上下文封装。

### 所有服务共用一个数据库

- 优点：部署最简单，可以跨表 JOIN。
- 缺点：跨服务 JOIN 会侵蚀服务边界；schema 变更相互影响；故障与慢查询的影响面大；无法把单个服务迁到独立集群。
- 否决理由：违反数据单一归属原则。

### 每个租户一个 schema 或一个数据库

- 优点：租户隔离最强，可以按租户备份恢复。
- 缺点：租户数量大（含 B2B2C 的客户层级），schema 或库的数量会爆炸；每次迁移要执行 N 遍；连接数与运维成本不可控。
- 否决理由：运维规模不可接受。大客户专属部署需要时，另写 ADR 评估。

### MySQL 8

- 优点：国内使用广泛，运维人员熟悉。
- 缺点：没有 RLS；DDL 不是事务性的；部分索引、jsonb 等能力较弱。
- 否决理由：无法提供数据库层的租户隔离兜底。

### 分布式 SQL（CockroachDB、YugabyteDB）

- 优点：原生水平扩展，多副本强一致。
- 缺点：CockroachDB 自 2024 年底起不再提供开源 Core 版；YugabyteDB 运维复杂度高，与 PostgreSQL 新特性存在滞后，延迟也更高。按服务分库后，单个服务的数据量在 PostgreSQL 的能力范围内。
- 否决理由：许可证或运维成本高，收益不明显。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §1、§3、§5.5、§5.10、§7.5、§9、§11
- 规范：[PostgreSQL 规范](../standards/database-postgresql.md)、[安全规范](../standards/security.md)
- 相关 ADR：[ADR-0008 存储提交点与幂等](0008-storage-commit-points-and-idempotency.md)、[ADR-0010 UUIDv7 标识符](0010-uuidv7-identifiers.md)、[ADR-0002 微服务架构与多模块工作区](0002-microservices-in-multi-module-workspace.md)
- 改动记录：[0001 仓库初始化](../0001-bootstrap-repo-and-standards.md)
