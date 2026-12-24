---
status: 已接受
date: 2026-12-24
decision-makers: 仓库所有者 + 架构组
---

# ADR-0032 代租户读操作由 apigw 审计：apigw 作为审计生产方，读审计以「同步发布并确认、失败即拒绝」代替 outbox

## 背景与问题

SEC-51 规定跨租户访问只允许平台管理员主体（`PlatformAdmin`）经 `X-Tenant-Id` 代为操作等两种情况，「两者都必须记录审计」。ADR-0028 规定业务审计由业务事务经 outbox 显式写入统一的 `AuditRecord`，只有 `audit: true` 的变更方法产生审计；决策之前，LOG-01 与 MQ-38 要求审计一律走 outbox，「保证与业务数据同事务、不丢失」，并禁止用运行日志代替业务审计。

apigw 设计（`docs/design/apigw.md`）落实代租户时发现：padm 代租户读取他租户的用户（含个人信息）、审计日志、登录日志、应用等 GET 请求，后端不写审计（这些方法 `audit = false`，也没有业务事务），只留下 apigw 访问日志；访问日志的保留期与防篡改都达不到 SEC-120 对审计的要求（≥ 180 天、只追加）。所有代租户请求都必经 apigw，apigw 能在一处覆盖 iam、product、device、pki 与以后接入的服务；但 apigw 没有数据库，读请求也没有业务事务，无法按 ADR-0028 走 outbox。

本 ADR **部分取代 ADR-0028**：在「业务审计由业务事务经 outbox 写入」之外增加两项受控例外——apigw 作为审计生产方；代租户读操作的审计以同步发布并确认代替 outbox。ADR-0028 的其余约定（`AuditRecord` 的字段结构、脱敏、iam-audit 的校验与幂等落库、跨租户副本等）不变，本类记录的 `action`、`resource_type`、`resource_name` 取值与对失败结果的记录按约定 3；ADR-0028 仍为「已接受」。

问题：代租户的读操作由谁、以什么可靠性保证写入业务审计？

## 决策驱动因素

- 合规：SEC-51 要求代租户访问都记录审计；审计保留 ≥ 180 天、只追加（SEC-120），不能以访问日志代替（LOG-01）。
- 不丢失、不放行：审计写不进去时不能放行跨租户读取。
- 实现集中：不在每个后端的读路径上开写事务，新服务接入不需要额外改动。
- 不重复：后端已审计的变更方法不再写第二条。
- 代价有界：代租户只限 padm，流量很低。

## 备选方案

- A：apigw 对代租户请求（主体带 `htid`）中 `AuthRule.audit = false` 的方法写一条 `AuditRecord`，拿到后端响应后同步发布到 `audit.apigw.delegation.access` 并等待 PubAck，再写回客户端；发布失败返回 503 并丢弃后端响应
- B：各后端的 `pkg/grpcx` 拦截器对带 `htid` 的主体，无论方法是否带 `audit` 注解都写一条审计
- C：不写审计，登记 SEC-51 偏差，以访问日志单独保留与平台审计管理员每周复核作为补偿

## 决策结果

选择：「A」。所有代租户请求都经 apigw，在这里补一处即可覆盖全部后端；读操作没有业务事务，LOG-01 要求 outbox 的目的是让审计与业务数据同事务，这里没有可以「同事务」的业务数据，改为「同步发布并确认、失败即拒绝」可以同样保证「放行即已审计」。

落地约定：

1. **范围**：主体带 `htid`（代租户改写过、目标租户不是本人租户）且路由的 `AuthRule.audit = false`。`audit = true` 的方法仍由后端审计，apigw 不重复写。P1 中 `audit = false` 的已认证方法全部是 GET；apigw 的路由表单测断言「已认证且非 GET 的路由都带 `audit = true`」，出现例外时由设计评审决定（非 GET 在发布失败时已经生效，不能简单改成 503）。
2. **生产方与 subject**：apigw 是这一类审计的唯一生产方（data-api 的 DLQ 重放按 ADR-0028 约定 1 例外），subject 为 `audit.apigw.delegation.access`（`mq.AuditSubject("apigw", "delegation", "access")`），`ce-type` 与 `Nats-Msg-Id` 按 ADR-0028 填写。NATS 授权允许 apigw 发布 `audit.apigw.>`。
3. **记录内容**：`source = apigw`；`tenant_id` = 目标租户（与 `ce-tenant` 相同）；`actor` 为 padm 用户，`actor_tenant_id` = `htid`（平台租户，iam-audit 据此在平台租户另存副本），`session_id` = `sid`；`method` 为 RPC 全名，`permission` 取 AuthRule 的权限码，`action` 固定为 `access`（与 subject 末段一致，iam-audit 校验；具体的读操作由 `method` 区分）；`resource_type` 取路由模板（如 `/api/v1/{name=users/*}`，不是 `iam.iot/User` 形式的资源类型）；`resource_name` 取路径变量，只有一个时为其值，多个时按变量名排序写成 `名=值` 并以 `&` 连接，没有路径变量时（列表请求）为空；`result`、`error_reason` 取拟写回客户端的响应：HTTP 状态小于 400 为成功，否则为失败并取错误体的 `reason`，包括转码失败、后端不可达等由 apigw 产生的错误；认证或限流阶段已被拒绝、没有转发的请求不写审计；`request_id`、`trace_id`、`client_ip` 照填，`occur_time` 与 `id` 取同一次时钟读数；`old_value`、`new_value` 为空，不读取、不记录请求体或响应体。
4. **可靠性**：拿到后端响应后、写回客户端之前同步发布并等待 PubAck，不随客户端断开而取消，超时取请求剩余截止时间与 `nats.publish_timeout` 的较小者。发布失败时 fail closed：丢弃后端响应，返回 503 `UNAVAILABLE`。后端用尽请求截止时间时没有剩余时间发布，同样按发布失败处理：返回 503 而不是 504，不返回任何后端数据，也没有审计记录。因此约束为「返回给客户端的代租户读取都有审计」。apigw 不在应用层重试发布；NATS 客户端库在无响应者时的短暂重发使用同一 `Nats-Msg-Id`，由 JetStream 去重；客户端重试是新的请求，另写一条记录。iam-audit 以（`id`, `created_at`）为主键幂等落库，`created_at` 取 `occur_time`。

### 影响

**正面**

- 代租户读操作满足 SEC-51，审计与其他业务审计同库、同保留期、同查询入口（`AuditService`），平台租户与目标租户都能查到。
- 一处实现覆盖全部后端，后端读路径不需要开写事务。

**负面**

- 代租户读请求多一次 PubAck 往返，响应需要先缓冲再写回；NATS 或 `AUDIT` 流不可用时代租户读请求返回 503（可用性让位于合规）。
- apigw 成为审计生产方之一，生产方不再都是「业务事务的拥有者」；记录不含前后值与查询条件：读取单个资源能证明「谁在何时读了哪个资源」，列表请求只能证明调用了哪个方法。`resource_type` 为路由模板，不能与业务审计按同一资源类型检索，检索代租户读取时按 `source = apigw` 与 `method` 过滤。
- 发布成功但写回客户端失败，或消息已写入但 PubAck 没有在时限内到达（客户端收到 503）时，审计记录了一次客户端没有收到结果的读取，属于安全方向的偏差。

### 确认方式

- 单测：`audit = true` 与 `false` 两个分支；记录字段构造（`actor_tenant_id`、`tenant_id`、`method`、`action`、`resource_*`、`result`）；路由表断言「已认证且非 GET 的路由都带 `audit = true`」。
- 集成测试：`AUDIT` 流不存在时代租户 GET 返回 503，后端响应不返回给客户端；NATS 未连接时返回 503。
- e2e：padm 代租户 GET 用户之后，在平台租户和目标租户的审计中都能查到 `source = apigw` 的记录。
- 指标与告警：`iot_apigw_delegation_audit_total{result}`、`IotApigwDelegationAuditFailing`。

## 各方案优缺点

### A apigw 审计后端未审计的代租户请求

- 好，因为所有代租户请求必经 apigw，一处覆盖全部后端，新服务接入无需改动。
- 好，因为发布失败即拒绝，不存在「放行了但没审计」的情况。
- 坏，因为需要两项对 ADR-0028 的受控例外（生产方、同步发布代替 outbox），代租户读请求的延迟与可用性受 NATS 影响。

### B 后端拦截器审计带 htid 的读方法

- 好，因为审计仍由资源的拥有者写出。
- 坏，因为每个服务的读路径都要开写事务（经 outbox），实现分散在各服务，新服务漏实现即形成缺口；读事务变写事务也影响只读副本的使用。

### C 登记偏差，以访问日志复核补偿

- 好，因为没有实现成本。
- 坏，因为不满足 SEC-51 与 LOG-01，访问日志的保留期与防篡改达不到审计要求，只能事后人工复核。

## 相关链接

- 设计文档：[docs/design/apigw.md](../design/apigw.md) 第 3、5.4、9、13 节；[docs/design/iam.md](../design/iam.md) 第 6.7、14 节
- 部分取代：[ADR-0028](0028-business-audit-pipeline.md)（审计只由业务事务经 outbox 写入：增加 apigw 代租户读审计的例外）
- 规范：[安全规范](../standards/security.md) SEC-51、SEC-120；[日志规范](../standards/logging.md) LOG-01；[NATS 消息规范](../standards/messaging-nats.md) MQ-38
- 改动记录：[0037 P1 apigw 设计与契约](../0037-apigw-design-and-contracts.md)、[0040 吊销、租户封禁与代租户](../0040-apigw-revocation-tenant-delegation.md)、[0110 P2 服务设计依赖的 ADR](../0110-p2-design-adrs.md)
