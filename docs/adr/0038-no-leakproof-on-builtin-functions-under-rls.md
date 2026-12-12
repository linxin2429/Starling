---
status: 已接受
date: 2026-12-12
decision-makers: 仓库所有者
---

# ADR-0038 行级安全表上不为内置函数加 LEAKPROOF，依赖非 LEAKPROOF 运算符的索引改写查询形式或不建

## 背景与问题

ADR-0006 约定带 `tenant_id` 的表一律 `ENABLE` + `FORCE ROW LEVEL SECURITY`，应用账号与迁移账号都没有 BYPASSRLS（PG-03、PG-22）。应用账号查询这些表时，RLS 策略是安全屏障（security barrier）：用户条件中只有 LEAKPROOF 的函数与运算符可以先于策略求值，也只有它们能作为索引条件；其余条件在策略之后逐行过滤。

device T2（改动记录 0064 第 2.3 节）在 100 万设备的数据集上以应用账号做 EXPLAIN，发现 `LIKE`（`textlike`）、jsonb 的 `@>`（`jsonb_contains`）与 `?`（`jsonb_exists`）都不是 LEAKPROOF：

- `device_name` 的前缀条件写成 `LIKE` 时走时间索引加过滤（106ms），改写为 `text_pattern_ops` 的 `~>=~` / `~<~` 范围比较（`text_pattern_ge` / `text_pattern_lt` 是 LEAKPROOF）后走 `idx_device_tenant_id_name`（0.2ms）。
- `tags` 条件用不上 GIN 索引 `idx_device_tags`，只能在租户内过滤：大租户稀有标签的列表约 37ms、计数约 131ms。在测试库以超级用户把两个 jsonb 函数标为 LEAKPROOF 后，GIN 位图扫描为亚毫秒级。

device 设计附录 A D-N-27 列出了三种处理方式，需要平台决定。

问题：RLS 表上的查询条件不是 LEAKPROOF 时，平台是否把相关内置函数标为 LEAKPROOF？服务如何设计这类表的索引？

## 决策驱动因素

- 租户隔离：RLS 是不依赖应用代码的兜底（ADR-0006），不能因性能而削弱它的保证。
- 可运维性：数据库安全基线应全部由迁移与部署流程声明，备份恢复、大版本升级、重建副本后自动成立。
- 最小权限：服务的迁移账号与运行账号都不是超级用户（PG-03）。
- 查询性能：大租户的列表与计数在语句超时（3s）与按租户的查询并发约束内完成。
- 写入与存储成本：用不到的索引只增加写放大与存储。

## 备选方案

- 以超级用户把相关内置函数（`jsonb_contains`、`jsonb_exists`、`textlike` 等）标为 LEAKPROOF
- 租户内检索走不带 RLS 的只读视图，由服务显式附加租户条件
- 为不能改写的检索建规范化检索表（如设备标签 `(tenant_id, key, value, device_id)` + B-tree），查询改为半连接
- 不标记；依赖非 LEAKPROOF 运算符的查询改写为 LEAKPROOF 运算符可用的形式，改写不了的不建对应索引、保持租户内过滤

## 决策结果

选择：「不标记，改写查询形式或不建索引」，因为它不改变 RLS 的安全屏障，也不需要超级用户在迁移体系之外维护系统目录；T2 的实测表明，能改写的条件（设备名前缀）改写后性能达标，改写不了的条件（`tags`）在租户内过滤时仍在语句超时之内，暂不需要规范化检索表带来的额外表、写放大与一致性维护。

落地约定：

1. 任何库都不对内置函数或扩展函数执行 `ALTER FUNCTION … LEAKPROOF`；服务的迁移与部署流程不包含这类语句。
2. 带 RLS 的表上，只为 LEAKPROOF 运算符可用的查询形式建索引。运算符是否 LEAKPROOF 以 `pg_proc.proleakproof` 为准（运算符查 `pg_operator.oprcode` 对应的函数）。T2 已确认：`=`（`texteq`、`uuid_eq`）、时间比较、`text_pattern_ops` 的 `~>=~` / `~<~` 是 LEAKPROOF；`LIKE`（`textlike`）、jsonb 的 `@>` 与 `?` 不是。同一类型的运算符不一定都是 LEAKPROOF，也不能按运算符名推断：例如 `numeric`、jsonb 与数组的 `=` 和大小比较都不是，具体列举见 PG-77。
3. 依赖非 LEAKPROOF 运算符的条件，能等价改写的改写为 LEAKPROOF 运算符：例如字符集为 ASCII 的前缀匹配改写为 `text_pattern_ops` 的范围比较（device `device_name`）。不能改写的不建对应索引（jsonb 的 GIN、`LIKE` 前缀用的 `text_pattern_ops`、`pg_trgm` 的 GIN 等），条件在 `tenant_id` 打头的索引范围内过滤，由语句超时、按租户的查询并发与计数截断控制最坏代价。
4. 大表上的新查询按 PG-37 附 EXPLAIN 时，以应用账号在 RLS 下执行；超级用户或表 owner 关闭 RLS 后的计划不能作为依据。
5. 本决策适用于全部使用 RLS 的服务。device 据此删除 `idx_device_tags`（改动记录 0073），DSL 的 `tags.<key>` 条件在租户内过滤。`pkg/db` 列表辅助的前缀条件（`LIKE`）同样只能在租户内过滤，只用于单租户数据量小的表；大表的前缀检索按约定 3 改写。

### 影响

**正面**

- RLS 的安全屏障保持 PostgreSQL 上游的语义，租户隔离不依赖额外的系统目录修改。
- 数据库安全基线全部在迁移中声明，备份恢复、大版本升级与新建副本后无需补做超级用户操作。
- 删除用不到的索引，减少写放大与存储（device 设备表少一个 GIN 索引）。

**负面**

- 不能改写的条件只能在租户内过滤，代价随租户规模线性增长：device 大租户（100 万设备）的稀有标签列表约 37ms、计数约 131ms。缓解：语句超时 3s、按租户的查询并发限制与计数截断（最多数到 100000）约束最坏代价；P5 压测验证。
- 服务设计索引时需要额外确认运算符是否 LEAKPROOF。缓解：规范新增 PG-77 并进入评审速查表；EXPLAIN 以应用账号在 RLS 下执行，用不上的索引会直接暴露。

### 确认方式

- 评审：迁移中没有 `ALTER FUNCTION … LEAKPROOF`；RLS 表上新增的索引所服务的查询条件都是 LEAKPROOF 运算符（PG-77）。
- 大表新查询的 EXPLAIN 以应用账号在 RLS 下执行，计划使用了预期的索引（PG-37）。
- device：数据层集成测试断言 `idx_device_tags` 不存在；`TestDeviceQueryExplain` 输出稀有标签的列表与计数在当前状态下的计划。

### 复审条件

- P5 压测中，依赖非 LEAKPROOF 运算符的检索（如大租户的 `tags` 条件）不满足语句超时或延迟目标。复审时优先评估备选方案「为不能改写的检索建规范化检索表」，结论写新 ADR。
- PostgreSQL 上游把相关函数标为 LEAKPROOF，或提供 RLS 下使用非 LEAKPROOF 索引条件的安全机制。

## 各方案优缺点

### 以超级用户把相关内置函数标为 LEAKPROOF

- 优点：查询与索引都不用改，`tags` 条件走 GIN 位图扫描（T2 实测稀有标签列表 1.8ms、计数 0.14ms）。
- 缺点：LEAKPROOF 要求函数不经报错或副作用泄露参数取值，上游没有标记就是不做这个保证，自行标记等于在没有依据的情况下放宽 RLS 的安全屏障；`ALTER FUNCTION` 修改的是系统目录，只能由超级用户在每个库执行，不在服务的迁移体系之内；系统目录中的函数属性不随 `pg_dump` 导出，逻辑备份恢复、大版本升级、按逻辑导入重建集群后会丢失，需要额外的部署步骤与巡检；影响该库上全部使用这些函数的查询。
- 否决理由：以安全保证换性能，且引入迁移体系之外、容易丢失的超级用户操作；当前性能在约束之内，没有必要。

### 租户内检索走不带 RLS 的只读视图

- 优点：视图以所有者身份读取底层表，查询条件不再受安全屏障限制，GIN 等索引可用。
- 缺点：视图所有者必须能绕过 RLS（BYPASSRLS 或关闭 FORCE），违反 PG-22 与「应用与迁移账号都没有 BYPASSRLS」的约定；租户隔离从数据库层的 fail-closed 退化为由每条 SQL 自觉附加 `tenant_id` 条件，漏写一次即跨租户读取；需要单独的安全评审与测试矩阵。
- 否决理由：削弱 ADR-0006 的租户隔离兜底，风险大于收益。

### 为不能改写的检索建规范化检索表

- 优点：检索条件变为等值比较（`text`、`uuid` 的 `=` 是 LEAKPROOF），在 FORCE RLS 下可以走 `tenant_id` 打头的 B-tree，稀有标签的列表与计数不再扫描整个租户；不需要超级用户操作，也不削弱 RLS。
- 缺点：多一张带 RLS 的表与迁移；每次写入标签要同步增删检索表的行，写放大高于 GIN（每个标签一行加一个 B-tree 条目）；检索表与 `tags` 列必须在同一事务内保持一致，需要额外的一致性测试与巡检；DSL 的 `tags.<key>` 编译从 `@>` / `?` 改为对检索表的半连接（`!=` 为反连接）。
- 暂不采用的理由：当前租户内过滤的代价（大租户稀有标签列表约 37ms、计数约 131ms）在语句超时与查询并发约束之内，增加的表、写放大与一致性维护不划算；作为复审时的优先方案保留。

### 不标记，改写查询形式或不建索引（选中）

- 优点：保持 RLS 的上游语义与 fail-closed 保证；不需要超级用户操作；用不到的索引被删除。
- 缺点：不能改写的条件只能在租户内过滤，大租户上代价较高。

## 相关链接

- 相关 ADR：[ADR-0006 PostgreSQL 按服务分库并启用 RLS](0006-postgresql-per-service-with-rls.md)
- 规范：[PostgreSQL 数据库规范](../standards/database-postgresql.md) PG-22、PG-37、PG-77
- 设计文档：[device 设计](../design/device.md) §5.5.2、§8.2、§8.6、§20 Q8、附录 A D-N-27
- 改动记录：[0064 device 设备、凭证、DSL 列表与计数](../0064-device-devices-secrets-dsl-count.md) 第 2.3 节（EXPLAIN）；[0073 删除设备标签 GIN 索引](../0073-device-drop-tags-gin-index.md)
- PostgreSQL 文档：[CREATE FUNCTION 的 LEAKPROOF](https://www.postgresql.org/docs/17/sql-createfunction.html)、[行安全策略](https://www.postgresql.org/docs/17/ddl-rowsecurity.html)
