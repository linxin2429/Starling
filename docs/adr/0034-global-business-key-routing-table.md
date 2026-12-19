---
status: 已接受
date: 2026-12-19
decision-makers: 仓库所有者 + 架构组
---

# ADR-0034 全平台唯一的设备侧业务键（productKey）由服务库中的平台级路由表保证唯一并定位租户，路由表由租户接口在业务事务内写入

## 背景与问题

`productKey` 由平台生成、全平台唯一、不可修改（设备协议 §2.1，总体设计 §5.1）。设备只携带 `productKey` 与 `deviceName`，接入层（connector）与 processor 在认证、校验时不知道租户，需要「按 productKey 找到租户与产品」。product 的产品表是租户表：开启 RLS（PG-22），只在 `pkg/db.InTx` 设置 `app.tenant_id` 的事务内读写；跨租户访问只能由 `<svc>_platform` 账号执行、只限登记的平台任务，并且每次写审计（PG-28）。

- 唯一性本身可以由产品表上的全局唯一索引保证（唯一约束不受 RLS 影响），但「按 productKey 查租户」是跨租户查询，在 RLS 下无法用应用账号完成；改用平台账号又不满足 PG-28（热路径上的查询不是平台任务，也不能逐次写审计）。
- iam 对同类问题（登录时租户未知）的解法是平台级表 `tenant` 加租户编码（ADR-0025），但 PG-27 规定平台级表「只允许平台级接口写入」，而产品由租户接口 `CreateProduct` 创建。
- device 与 pki 不需要各自的路由表。device 按 `productKey` 经本路由表取得租户与产品，再在该租户事务内按 `(product_id, deviceName)` 查设备（ADR-0035 约定 2）。pki 的证书指纹记录在租户数据中，connector 从经 device 核实的认证上下文取得租户后再核验指纹（ADR-0039）。以后出现其他设备侧携带、需要在租户未知时定位租户的全平台唯一业务键，会遇到与 `productKey` 相同的问题。

问题：全平台唯一、设备侧携带、需要在租户未知时定位租户的业务键，怎样在 RLS 与 PG-27 / PG-28 下保证唯一并完成路由？

## 决策驱动因素

- 热路径查询不使用平台账号、不逐次写审计（PG-28 的平台任务定位）。
- 唯一性由数据库约束保证，并发创建不会产生重复键。
- 路由信息只含不可变的标识，不泄露租户业务数据。
- 业务键删除后不复用（设备可能仍携带旧键）。
- 写入与业务数据原子：不出现「有路由无产品」或「有产品无路由」。

## 备选方案

- A：服务库中的平台级路由表（无 `tenant_id` 列，读取不受租户限制），只含业务键、所属租户、资源 ID 与删除墓碑；由租户接口在创建业务对象的同一事务内写入
- B：租户表上的全局唯一索引 + 平台账号按业务键查询租户
- C：把业务键编码进租户信息（如 `productKey` 前缀携带租户编码）
- D：iam 维护全平台业务键注册表，各服务经 gRPC 登记与查询

## 决策结果

选择：「A」。它与 iam `tenant` 表的定位方式一致：先在读取不受租户限制的平台级表中按业务键取出租户，再以 `WithTenant` 进入租户事务读取业务数据；应用账号即可完成，不需要平台账号。为此对 PG-27 增加一个受控例外：路由表可由租户接口在业务事务内写入，写入由只约束写入的 RLS 策略与列级 GRANT 限定在本租户的行。

落地约定：

1. **表结构**：`<领域>_<键名>_route`（product 为 `product_key_route`），属于 PG-27 的平台级表（不含 `tenant_id` 列，读取不受租户限制，表 COMMENT 注明「平台级路由表」），列只有：`id`、业务键（唯一约束）、`owner_tenant_id`、资源 ID（唯一约束）、`deleted_at`（墓碑）与 PG-12 的其余必备列。禁止存放显示名、配置等任何业务数据。与普通平台级表不同，路由表启用**只约束写入**的 RLS（`ENABLE` + `FORCE`）：
   - `FOR SELECT USING (true)`；
   - `FOR INSERT WITH CHECK (owner_tenant_id = current_setting('app.tenant_id')::uuid)`；
   - `FOR UPDATE USING (owner_tenant_id = current_setting('app.tenant_id')::uuid AND deleted_at IS NULL) WITH CHECK (owner_tenant_id = current_setting('app.tenant_id')::uuid AND deleted_at IS NOT NULL)`：插入后唯一允许的更新是写墓碑，已有墓碑的行对更新不可见。

   应用账号只授予 `SELECT`、`INSERT` 与 `UPDATE (deleted_at, updated_at, updated_by)`，不授予 `DELETE`、`TRUNCATE`（迁移显式撤销）。这样「只能写本租户的行、行永不删除、键与所属租户不可改、墓碑只能写一次且不能清除或改写」由数据库保证，不只依赖代码断言。
2. **写入**：只在创建业务对象的租户事务内 `INSERT`（与业务行同一事务，`pkg/db.InTx` 设置了租户，写入策略据此校验）；删除业务对象时在同一事务内写 `deleted_at`，行永不删除，业务键永不复用。业务对象的后续清理（如 product 的 P4 删除 saga）保留路由墓碑行。写入用 `INSERT … ON CONFLICT (<业务键>) DO NOTHING RETURNING id`：没有返回行即键已被占用，在同一事务内重新生成并重插（不产生使事务中止的唯一约束错误），最多 3 次，仍冲突返回 `INTERNAL`。其他代码路径不得修改路由表。
3. **读取**：按业务键查询时先在 `pkg/db.TenantOptional()` 事务中读路由表，`deleted_at` 非空视为不存在；取得 `owner_tenant_id` 后再以 `WithTenant` 读业务表，并校验业务行的键与路由一致。路由表只被服务自身的内部接口使用，不经任何对外 API 暴露。其他服务（connector、processor、device 等）不直接读路由表，经 product `InternalService` 按 `productKey` 取得租户与产品，由 `pkg/productclient` 在进程内缓存，并对不存在的 `productKey` 做负缓存（ADR-0033）；路由表与业务表的查询只在缓存未命中时发生。
4. **审计**：路由行随业务对象的创建 / 删除审计，不单独审计；读取不审计（不是 PG-28 的跨租户访问：路由表本身不属于任何租户）。
5. **适用范围**：仅限「设备侧携带、全平台唯一、需要在租户未知时定位租户」的业务键。目前只有 product 的 `productKey`（`product_key_route`）一张路由表；device 不采用（路由键 `productKey` 已有路由表，ADR-0035 约定 2），pki 不采用（指纹核验时租户已知，ADR-0039）。其他服务的同类业务键按约定 1–4 实现，在该服务的设计中登记并经评审，不需要新的 ADR。
6. **规范**：PG-27 增加本例外的说明（引用本 ADR）。

### 影响

**正面**

- 缓存未命中时，按业务键路由只需两次主键 / 唯一索引查询，应用账号即可完成；RLS 对业务表的保护不变。
- 唯一性与原子性由同一事务与唯一约束保证；业务键永不复用。

**负面**

- 平台级表出现了由租户接口写入的例外，评审时需要识别「路由表」与普通平台级表的区别。缓解：命名固定为 `*_route`、列集合固定、只允许同事务写入，写入由 RLS 写入策略与列级 GRANT 在数据库层约束，集成测试覆盖。
- 唯一约束冲突暴露「该随机键已被占用」：键由平台随机生成（`productKey` 为 11 位 base62，约 5.2 × 10^19 种），租户不能指定，不构成枚举面。

### 确认方式

- 集成测试：
  - 并发创建不产生重复键；以注入的固定键模拟冲突时换键成功；业务事务回滚时路由行一并回滚；删除后按键查询返回不存在。
  - `owner_tenant_id` 与事务租户不一致的插入被写入策略拒绝；他租户的更新影响 0 行。
  - 所属租户只能写一次墓碑：不写墓碑的更新被写入策略拒绝；已有墓碑的行对更新不可见，清除或改写墓碑的更新影响 0 行。
  - 应用账号不能删除行、不能 `TRUNCATE`、不能修改业务键、资源 ID 与 `owner_tenant_id`。
- 注释完整性与平台级表清单测试（PG-19、PG-27）中登记路由表（单列为「只约束写入的 RLS」）。

### 复审条件

- 路由表需要承载业务键以外的字段，或需要跨服务共享。

## 各方案优缺点

### A：平台级路由表

- 优点：应用账号完成路由；与 iam 的 `tenant` 表思路一致；以后出现的同类业务键可沿用同一做法。
- 缺点：PG-27 需要例外说明。

### B：全局唯一索引 + 平台账号查询

- 优点：不新增表。
- 缺点：热路径使用平台账号，违反 PG-28 的「只限登记的平台任务」与逐次审计要求；平台账号的连接池成为热路径依赖。

### C：业务键编码租户

- 优点：无需查表。
- 缺点：`productKey` 格式已冻结（`^[A-Za-z0-9]{8,32}$`，默认 11 位），编码租户会泄露租户信息并缩小随机空间；租户迁移后键必须改变。

### D：iam 维护全平台注册表

- 优点：集中管理。
- 缺点：iam 不拥有产品数据（LAY-41）；热路径多一跳跨服务调用；业务键与业务对象的创建无法原子完成。

## 相关链接

- 总体设计：[总体设计](../architecture/platform-design.md) §5.1
- 协议规范：[设备协议](../protocol/device-protocol-v1.md) §2.1
- 设计文档：[product 设计](../design/product.md) §4 D1、§8.3；[device 设计](../design/device.md) §4 D2；[iam 设计](../design/iam.md) §8.3
- 规范：[PostgreSQL 规范](../standards/database-postgresql.md) PG-12、PG-22、PG-27、PG-28；[分层规范](../standards/layering.md) LAY-41
- 相关 ADR：ADR-0006（PostgreSQL 分库与 RLS）、ADR-0025（登录标识与租户路由）、ADR-0033（产品配置的下游读取与缓存失效）、ADR-0035（设备认证上下文，约定 2）、ADR-0039（设备证书绑定）
- 改动记录：[0046 P1 product 设计与契约](../0046-product-design-and-contracts.md)、[0099 P2 前置 ADR 评审与接受](../0099-p2-adr-acceptance.md)
