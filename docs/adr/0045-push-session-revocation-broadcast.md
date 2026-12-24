---
status: 已接受
date: 2026-12-24
decision-makers: 仓库所有者 + 架构组
---

# ADR-0045 会话吊销、租户停用与用户授权变化广播给每个 push 副本，约 5 秒内生效，广播丢失时以令牌到期兜底

## 背景与问题

push 用 iam 签发的用户访问令牌认证 WebSocket 与 SSE 连接，连接建立后长期保持。角色权限与部门树的变化经 `dom.iam.permission.changed` 广播到每个副本（ADR-0026 约定 6），但下面三类变化只通知 apigw：

| 变化 | iam 发布的事件 | apigw 的处理 |
|---|---|---|
| 注销、强制下线、改密、禁用或删除用户等会话吊销 | `dom.iam.token.revoked`，`refresh_allowed = false`，带 `session_ids` | 拒绝这些会话的令牌 |
| 用户的角色或部门变化 | `dom.iam.token.revoked`，`refresh_allowed = true`，带 `min_user_version` | 要求刷新令牌 |
| 租户停用 | `dom.iam.tenant.disabled`，带 `change_time` | 拒绝该租户的请求 |

push 不经过 apigw，也不能读取 apigw 的吊销表（LAY-41）。不处理这些事件时，被强制下线的用户在访问令牌到期之前（最长 15 分钟）仍能收到实时数据，慢于 apigw 的 5 秒。

MQ-19 只允许把 core 订阅用在「清除进程内缓存」的广播上，断开连接不在其内，因此需要新的决策。

本 ADR **部分取代 ADR-0026**：约定 10 中「订阅方必须保存每个租户已应用的版本并只接受更大的事件」不适用于 push。push 不保存租户状态，只按令牌 `iat` 与 `change_time` 判定，记录 20 分钟后过期，旧事件重投不会造成长期封禁。apigw、connector 等保存租户状态的订阅方仍按约定 10 执行，ADR-0026 仍为「已接受」。

问题：怎样让这三类变化在约 5 秒内作用于 push 的全部副本？

## 决策驱动因素

- 时效：与 apigw 相同，正常路径 P99 5 秒内生效。
- 每个副本都要收到：连接分布在全部副本上。
- 旧令牌不能在断开后立即重新连接。
- 不增加 iam 的调用量与接口，不读取其他服务的存储。
- 丢失有明确的上界：推送是只读数据，最坏情况可以接受一个访问令牌有效期。

## 备选方案

- A：两个 subject 作为 MQ-19 的受控例外，由 push 的每个副本 core 订阅，并在内存中保留吊销记录
- B：push 每 30 秒按连接的 `sid` 与租户，向 iam 新增的内部只读方法批量复核
- C：push 以 durable 消费后写入自己的共享存储，再通知各副本
- D：保持现状，以访问令牌到期为准

## 决策结果

选择：「A」。每个副本直接收到事件，不需要新的接口与存储；iam 已发布的事件字段足以判定。

约定：

1. **订阅**：push 的每个副本对 `dom.iam.token.revoked` 与 `dom.iam.tenant.disabled` 各建立一个不带队列组的 core 订阅，经 `pkg/mq/broadcast` 实现，不创建 JetStream consumer。两项登记为 MQ-19 的第五、六项受控例外，用途限定为「撤销 push 进程内已授予的推送授权」。
2. **处理**：

   | 事件 | 已有连接 | 吊销记录 |
   |---|---|---|
   | `token.revoked`，`refresh_allowed = false` | 关闭 `session_ids` 中的会话 | （租户，会话） |
   | `token.revoked`，`refresh_allowed = true` | 该用户（`user_id`）令牌 `uv` 小于 `min_user_version` 的会话立即暂停推送；WebSocket 要求换令牌、逾期关闭，SSE 直接以 `TOKEN_REFRESH_REQUIRED` 结束 | （租户，用户）→ `min_user_version` 的最大值 |
   | `tenant.disabled` | 关闭该租户中令牌 `iat` 早于 `change_time` 加 5 秒的会话 | 租户 → `change_time` 的最大值 |

   5 秒与 iam 拒绝为停用前的会话刷新令牌时使用的余量相同。停用满 5 秒之后登录的会话不受影响，迟到或重复的停用事件也不会断开它们，因此不需要订阅 `tenant.enabled`。停用后 5 秒内重新启用并登录的会话会被拒绝，iam 同样拒绝为它刷新令牌，用户重新登录即可；`iat` 按整秒截断，边界上不足 1 秒的误拒在刷新令牌后消失。
3. **吊销记录**：保存在每个副本的内存中，保留 20 分钟，不短于访问令牌最长寿命加时钟偏差；条数有上限，超过时淘汰最早到期的记录并计数。认证与换令牌时按同样的规则核对，命中时拒绝；会话登记之后再核对一次，避免事件恰好在认证期间到达时被漏掉。
4. **合并规则**：会话取并集，`min_user_version` 与 `change_time` 取最大值。重复与乱序不影响结果，不按 `aggregate_version` 丢弃。
5. **丢失的兜底**：core 订阅至多一次。NATS 断开期间错过的事件、订阅经服务器确认之前发生的吊销，以及因条数上限被淘汰的记录，以访问令牌到期（≤ 15 分钟）为准：连接在 `exp` 到达时关闭，iam 不为已吊销的会话与停用前的会话刷新令牌。`pkg/mq/broadcast` 在订阅确认、重连与慢消费者丢弃消息时调用的 `Handler.Reset` 对这两项不清空吊销记录，只计数并记录日志；不要求全部会话重新认证。
6. **授权**：push 的 NATS 用户增加这两个 subject 的订阅权限，没有发布权限；`dom.iam.>` 仍只有 iam 可以发布。两个 subject 另有 apigw 的 durable 消费者，会进入 DLQ，因此 data-api 保留重放权限，不列入 MQ-65 的拒绝清单。

```mermaid
sequenceDiagram
  autonumber
  participant I as iam
  participant N as NATS
  participant G as apigw（durable）
  participant P as push 各副本（core 订阅）
  participant C as 客户端
  I->>N: dom.iam.token.revoked（经 outbox）
  par
    N->>G: 写入吊销表
  and
    N-)P: 每个副本各收到一份
    P->>P: 写入内存吊销记录
    P-->>C: 关闭匹配的会话
  end
  C->>P: 用原令牌重新连接
  P-->>C: 命中吊销记录，拒绝
```

### 影响

**正面**

- 三类变化在 push 上与 apigw 同等时效，不需要 iam 新增接口。
- 吊销记录只在内存中，push 仍然没有存储依赖。

**负面**

- 出现约定 5 的情形时，生效时间退回到令牌到期，最长 15 分钟。影响限于只读的实时数据。缓解：重连、丢弃与淘汰次数有指标和告警。
- 每个副本都会收到全部租户的吊销事件。缓解：事件频率由登录、注销与管理操作决定，远低于推送流量。
- data-api 被攻破时可以伪造这两类事件使推送连接断开，只影响可用性，不泄露数据。它原本就能以同样方式影响 apigw（MQ-65 已登记的剩余风险）。

### 确认方式

- 集成测试（两个副本）：强制下线、停用租户后 5 秒内两个副本上的连接都关闭，用原令牌重新连接被拒绝；用户角色变化后立即停止推送并要求换令牌；重复、乱序的事件结果相同；租户停用满 6 秒后重新启用并登录的会话，不受迟到的停用事件影响。
- 集成测试：NATS 断开期间发生的吊销，最迟在令牌到期时生效。
- 并发测试：认证过程中到达的吊销不会漏掉。
- `make smoke`：push 不能发布 `dom.iam.>`。

### 复审条件

- 推送开始承载写操作，或包含不能接受 15 分钟兜底的敏感数据。
- 吊销事件的频率高到影响副本处理推送。

## 各方案优缺点

### A core 广播加内存吊销记录

- 优点：时效与 apigw 相同；复用已有事件、字段与广播组件。
- 缺点：至多一次，需要兜底；MQ-19 的例外增加到六项。

### B 定时向 iam 批量复核

- 优点：以 iam 的权威状态为准，不受广播丢失影响。
- 缺点：生效时间为一个周期（30 秒），达不到 5 秒；iam 增加接口与持续的查询，用量随连接数增长；iam 不可用时仍要决定放行还是断开。否决理由：时效不足，代价更高。

### C durable 消费后写共享存储

- 优点：不丢事件，新启动的副本也能读到。
- 缺点：push 要引入 Valkey 与自己的吊销表，写入之后仍需要另一条途径通知各副本；与 apigw 的吊销表重复，还要处理同样的丢失检测（ADR-0031）。否决理由：对只读推送过重。

### D 保持现状

- 优点：没有开发成本。
- 缺点：强制下线后最长 15 分钟仍能收到数据。否决理由：不满足所有者要求的时效。

## 相关链接

- 设计：`docs/design/push.md`、[P2 数据面共享契约](../design/data-plane.md) §5.15、§17.2
- 规范：[NATS 消息规范](../standards/messaging-nats.md) MQ-19、MQ-44、MQ-65；[安全规范](../standards/security.md) SEC-41
- 相关 ADR：[ADR-0026 会话与吊销](0026-session-refresh-family-and-revocation-fanout.md)、[ADR-0031 apigw 状态恢复](0031-apigw-state-loss-detection-and-recovery.md)
- 改动记录：[0110 P2 服务设计依赖的 ADR](../0110-p2-design-adrs.md)
