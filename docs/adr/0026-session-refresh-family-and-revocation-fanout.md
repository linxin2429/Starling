---
status: 已接受
date: 2026-11-09
decision-makers: 仓库所有者 + 架构组
---

# ADR-0026 会话即 refresh 令牌族（代数 + HMAC），令牌失效经 DOMAIN 事件交给 apigw，权限变更经 core 订阅广播到每个副本

## 背景与问题

总体设计 §5.10 与 SEC-40 / SEC-41 要求：访问令牌 15 分钟、携带 `perm_ver`，权限变更即时生效；refresh token 只存哈希、每次轮换、重放即吊销；apigw 检查会话吊销表。落地时有三个跨服务问题：

1. refresh 令牌族怎么存：每次轮换都插一行哈希，表随刷新线性增长（5 万会话 × 每天 96 次）；只存最近一两个哈希又无法识别更早的被盗令牌。
2. 吊销信息怎么到 apigw：会话归 iam，吊销表在 apigw 自有的 Valkey 里（总体设计 §2），iam 不能写别人的 key（LAY-41），apigw 也不能在每个请求上同步调用 iam（LAY-43）。
3. 权限变更怎么到每个副本：`pkg/authz.Authorizer` 要求每个服务副本都调用 `ObserveVersion`，但 JetStream durable consumer 在多副本间负载均衡，只有一个副本收到；MQ-44 又禁止业务数据使用临时 consumer。

问题：会话 / refresh 令牌族的存储模型，以及令牌失效与权限变更信息的分发方式是什么？

## 决策驱动因素

- 安全：任何一代旧 refresh token 被使用都能识别为重放并吊销整个族；库泄露不能直接得到可用令牌。
- 存储：会话表规模与刷新次数无关。
- 并发：多页签同时刷新不能误判为重放。
- 架构边界：LAY-41、LAY-43、MQ-38（经 outbox）、MQ-44。
- 时效：吊销与权限变更 P99 5 秒内生效。

## 备选方案

- refresh 存储：
  - R1：会话行存 `refresh_salt` 与当前代数；令牌为 `代数 + HMAC(服务端密钥, 租户 ‖ 会话 ‖ 代数 ‖ 盐)`
  - R2：每次轮换插入一行令牌哈希（`refresh_token` 表）
  - R3：只存当前与上一代令牌的哈希
- 吊销分发：
  - V1：iam 经 outbox 发 `dom.iam.token.revoked`，apigw 用一个 durable 消费并写自有吊销表
  - V2：apigw 每个请求同步调用 iam 检查会话
  - V3：iam 直接写 apigw 的 Valkey
- 权限变更分发：
  - P1：各服务副本对 DOMAIN 上的 `dom.iam.permission.changed` 建立 core 订阅（无队列组）
  - P2：每个副本一个 durable consumer（`<svc>-dom-perm-<instance>`）
  - P3：Valkey pub/sub

## 决策结果

选择：「R1 + V1 + P1」。

落地约定：

1. 一次登录 = 一个会话 = 一个 refresh 令牌族。`session` 行保存 `refresh_salt`（32 字节随机）、`refresh_generation`、`refreshed_at`、空闲与绝对过期时间；不保存任何由令牌派生的值。
2. refresh token：`rt1.{kid}.{tenant32}.{session32}.{generation}.{mac}`，`mac = base64url(HMAC-SHA256(refresh.keys[kid], "iot-rt1\x00" ‖ 租户 ID 16 字节 ‖ 会话 ID 16 字节 ‖ 代数 uint64 大端 ‖ refresh_salt 32 字节))`。MAC 输入为带域分隔前缀的定长二进制，没有拼接歧义；MAC 密钥只用于这一用途。密钥多版本（kid），轮换时旧 kid 保留到会话绝对超时。
3. 刷新：无锁读会话取 `user_id` → `iam_user` 行 `FOR SHARE` → 会话行 `SELECT … FOR UPDATE`（全局锁顺序 `tenant_setting` → `role` / `department` → `iam_user` → `session` → `app`，见设计文档第 5.3 节）→ 常量时间校验 MAC → 代数等于当前值则代数加一并签发；等于当前值减一且距上次轮换不超过 `refresh.reuse_grace`（默认 5 秒）则**重新计算并返回当前代令牌**（不吊销，兼容多页签）；其余旧代数一律视为重放：吊销会话、写登录日志、发令牌失效事件、返回 `REFRESH_TOKEN_REUSED`。会话早于租户的 `sessions_not_before`（停用租户时设置）时拒绝刷新。
4. 令牌失效事件 `dom.iam.token.revoked`（`TokenRevokedPayload`）经 outbox 发布，apigw 以 durable `apigw-dom-token` 消费并写入自有吊销表（共享 Valkey，单个消费者即可让所有 apigw 副本生效）。**判定不比较时间**：
   - 会话类（注销、强制下线、改密、禁用、删除、重放、超额挤下线，`refresh_allowed = false`）：事件列出全部被吊销的会话 ID（取自 `UPDATE session … RETURNING id`，超过 100 个拆成多条），apigw 拒绝 `sid` 属于这些会话的任何访问令牌，条目 TTL ≥ 访问令牌最长寿命 + 时钟偏差（取 20 分钟）。刷新事务对会话行 `FOR UPDATE`，与吊销串行，刷新出的令牌 sid 不变，同样被拒。
   - 授权类（分配角色、修改部门，`refresh_allowed = true`）：`iam_user.authz_version` 加一，访问令牌新增声明 `uv`；事件携带 `min_user_version`，apigw 拒绝该用户 `uv` 更小的令牌（返回需刷新）。登录对 `iam_user` 行 `FOR UPDATE`（登录随后更新该行，取排他锁避免共享锁升级死锁）、刷新对其 `FOR SHARE`，再读角色与部门，与 `authz_version` 递增借行锁串行，读到旧角色的令牌必然带旧 `uv`。签发路径先读租户 `perm_version`、再读角色与数据范围：交错时只会得到「旧 pv + 新数据范围」，被判为陈旧后刷新即可，不会签出「新 pv + 旧数据范围」。
   - 事件的 `aggregate_version` 为 0；apigw 对 sid 取并集、对 `min_user_version` 取最大值，重复与乱序都安全，不按版本丢弃。不比较 `iat` 也消除了 JWT 秒级精度与 iam 副本时钟偏差带来的误放与误拒。
   - apigw 吊销表丢失时以 `DeliverByStartTime(now − 20m)` 重放 DOMAIN 重建。
5. 用户级变化（分配角色、修改部门）只递增该用户的 `authz_version`，**不**递增租户版本。
6. 租户 `perm_version` 只在角色权限、角色数据范围、角色删除、平台目录升级使内置角色变化时递增；部门结构变化只递增独立的 `org_tree_version`（令牌不含部门展开结果，部门变化不使令牌失效，只让展开缓存失效）。两个版本的变化都经 outbox 发 `dom.iam.permission.changed`（载荷带两个当前值，`aggregate_version = 0`）。各服务（含 iam、apigw）每个副本经 `pkg/iamclient` 订阅器对该 subject 建立**不带队列组**的 core 订阅：`perm_version` 变大时 `Authorizer.ObserveVersion`，`org_tree_version` 变大时清除部门展开缓存。
7. 至多一次的补偿与防伪造：订阅器在 NATS 重连与 slow consumer 丢消息时 `Authorizer.Purge()` 并清空展开缓存（`pkg/mq` 新增钩子）；版本经 `Authorizer.ObserveVersionBounded`（P-A1 新增）提升：没有已观测的基准、或单次跳变超过上限（默认 1000）时只清该租户缓存、不提升版本，由下一次加载从 `Grant.Version` 观测；`dom.iam.>` 只允许 iam 的 NATS 用户发布（data-api 的 DLQ 重放授权显式排除两个广播 subject）。最终兜底为 authz 缓存 TTL（5 分钟），且新令牌（新 pv）不受影响。
8. 这是 core 订阅一个 JetStream subject 的新用法（缓存失效广播），在 `docs/standards/messaging-nats.md` 登记为 MQ-19 的受控例外，并在 MQ-44 注明它不创建 JetStream consumer；第 13 节登记各服务对该 subject 的 sub 授权与 `dom.iam.>` 的发布授权。
9. **第二项广播：`dom.iam.app.changed`**。apigw 的 AK 缓存（`ResolveAccessKey` 结果，≤ 60 秒）在每个副本进程内，durable 只能让一个副本失效，因此 apigw 的每个副本对 `dom.iam.app.changed` 同样建立不带队列组的 core 订阅：列出的 AK 失效，`app_id` 为空（租户关闭 `open_api`）时该租户的全部 AK 失效；NATS 重连与 slow consumer 时清空全部 AK 缓存；60 秒 TTL 兜底。适用条件与第 8 条相同（幂等、可丢失、只清进程内缓存、有 TTL 兜底），登记为 MQ-19 的第二项受控例外。
10. 租户状态事件（`tenant.created` / `updated` / `disabled` / `enabled`）的 `aggregate_version` 为 `tenant.revision`，订阅方**必须**保存每个租户已应用的版本并只接受更大的事件：apigw 的租户封禁条目没有 TTL，多副本共用 durable 时旧的 `disabled` 可能在 `enabled` 之后重投，不比较版本会无限期封禁租户。

### 影响

**正面**

- 会话表规模只与会话数有关；任何一代旧令牌的重放都能识别（MAC 可验证该代确实由服务端签发过）。
- 多页签并发刷新在宽限期内幂等，不误杀会话。
- 吊销与权限变更都经 outbox，与业务写入原子；apigw 与 iam 不互相访问存储。
- 用户级编辑与部门结构变化都不会让整个租户的令牌失效。
- 吊销判定与时间无关，重复、乱序、时钟偏差都不影响正确性。

**负面**

- refresh MAC 密钥成为新的机密（与 JWT 私钥同级保管）；同时泄露数据库与该密钥才能伪造令牌。缓解：密钥经 secret 文件注入、生产拒绝开发密钥、支持 kid 轮换。
- 「只存盐与代数」不是 SEC-41 原条文「只存哈希」的字面做法；所有者已确认它满足规范意图（库泄露不能得到可用令牌，设计文档 Q7），SEC-41 已随改动记录 0024 修订为「服务端不保存可直接使用的 refresh token（只存哈希或服务端 MAC 状态）」。
- 访问令牌新增 `uv` 声明，`pkg/authn` 需要扩展（P-A1）；apigw 的吊销表需要同时维护 sid 集合与用户 uv 下限。
- 宽限期内重放者可以拿到与合法客户端相同的新令牌。缓解：宽限期默认 5 秒、可配为 0；重放检测指标与告警。
- core 订阅是至多一次，极端情况下旧令牌最长在缓存 TTL 内沿用旧权限、已禁用应用的 AK 最长 60 秒内仍可用。缓解：重连与 slow consumer 时整体清缓存、authz TTL 5 分钟、AK 缓存 TTL 60 秒、指标监控 NATS 慢消费者。

### 确认方式

- 单测（Fake 时钟）：当前代、宽限期内上一代、超出宽限的上一代、更旧代数、篡改 MAC、篡改租户段。
- 集成测试：outbox → DOMAIN → durable 与多个 core 订阅者都收到（`permission.changed` 与 `app.changed`）；重复投递与乱序不影响结果；同一用户连续吊销两个会话都生效；分配角色与登录并发时不产生「旧角色 + 新 uv」的令牌；NATS 断开重连后旧令牌重新被判为陈旧。
- 指标：`iot_iam_token_refresh_total{result}`、`iot_iam_perm_version_bumps_total`、吊销生效延迟（apigw 侧）。

## 各方案优缺点

### R1 代数 + HMAC

- 好，因为完整重放检测、存储恒定、可幂等重发。
- 坏，因为引入一把服务端密钥。

### R2 每代一行哈希

- 好，因为与规范字面一致、无额外密钥。
- 坏，因为表随刷新线性增长（每天约 500 万行），需要清理任务与分区。

### R3 只存两代哈希

- 好，因为存储小。
- 坏，因为攻击者持续刷新后，合法用户手中的更旧令牌只会被判为「无效」而不是「重放」，攻击者的会话不会被吊销。

### V2 同步检查 / V3 直写 apigw Valkey

- V2 坏，因为热路径同步跨服务调用（LAY-43），iam 故障直接放大为全站故障。
- V3 坏，因为违反数据单一归属（LAY-41），apigw 改动 key 结构会破坏 iam。

### P2 每副本 durable / P3 Valkey pub/sub

- P2 坏，因为副本伸缩会残留 durable，需要清理机制，且违背 durable 命名登记规则。
- P3 坏，因为让所有服务额外依赖 Valkey 订阅，且同样是至多一次。

## 相关链接

- 设计文档：[docs/design/iam.md](../design/iam.md) 第 5.3、6.2、6.3、6.5、10 节
- `pkg/authz` 的 `ObserveVersion` / `Invalidate`（L-14）；apigw 吊销检查（L-15）
- 改动记录：[0024 P1 iam 设计与契约冻结](../0024-iam-design-and-contracts.md)
