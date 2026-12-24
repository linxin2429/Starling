---
status: 已接受
date: 2026-12-24
decision-makers: 仓库所有者 + 架构组
---

# ADR-0043 没有 PostgreSQL 的服务对登记过的写操作同步发布审计，执行前后各写一条

## 背景与问题

ADR-0028 约定 2 规定业务审计由 biz 用例在业务事务内调用 `Auditor.Record`，经 outbox 与业务数据一起提交。connector 与 processor 没有 PostgreSQL（总体设计 §2），但各有由用户发起的写操作：

- connector 的踢线 `DisconnectDeviceSession`，关闭一个设备会话；
- processor 的 `OpenProcessorScriptCircuit`、`ResetProcessorScriptCircuit`，人工打开或重置脚本熔断。

这些操作必须审计（SEC-120），却没有可以同事务提交的业务数据，也没有 outbox。

本 ADR **部分取代 ADR-0028**，只限按第 1 条登记的方法：约定 2 的「在业务事务内经 outbox 写入」改为同步发布；约定 4 的「每个被改动的资源记录一条」「只记录成功的变更」与 P4 拦截器补记失败，改为按第 2、3 条写两条并记录失败，拦截器不再重复记录。ADR-0028 的其余约定（消息格式、脱敏、iam 的校验与幂等落库、平台租户副本）不变，ADR-0028 仍为「已接受」。

问题：没有 PostgreSQL 的服务怎样保证「执行过的操作都有审计」，并使审计如实反映执行结果？

## 决策驱动因素

- 不遗漏：审计写不进去时不执行操作。
- 如实：没有执行、执行失败与结果未知的操作不能记为成功。
- 代价相称：这些操作由人工发起，频率很低，只改变运行时状态。
- 统一：沿用 `AuditRecord`、`AUDIT` 流与 `iam-audit`，查询入口不变。

## 备选方案

- A：执行前同步发布「已请求」记录并等待 PubAck，执行后再同步发布结果记录
- B：只在执行前同步发布一条
- C：只在执行后同步发布一条
- D：为这两个服务引入 PostgreSQL 与 outbox
- E：把操作交给有 PostgreSQL 的服务，经领域事件驱动执行

## 决策结果

选择：「A」。执行前的记录保证不遗漏，执行后的记录保证如实；两条都等待 PubAck，不需要新的存储。

约定：

1. **适用条件**，须同时满足：
   - 服务没有 PostgreSQL；
   - 操作只改变运行时状态（连接会话、熔断的人工干预），状态丢失后回到默认行为，不影响业务数据；
   - 方法已登记到日志规范 LOG-01，初始清单见第 5 条。
2. **执行前**：完成鉴权、参数校验与能够提前判定的失败之后，发布「已请求」记录并等待 PubAck，成功后才执行。
   - `action` 以 `_requested` 结尾，`result` 为 `RESULT_SUCCEEDED`，表示请求已受理；`old_value` 为变更前的值，没有时为空。
   - 发布失败时不执行，返回 `UNAVAILABLE`。
   - 在此之前就失败的请求不写审计。
3. **执行后**：发布结果记录并等待 PubAck，不受请求取消与请求超时影响，另设自己的时限。
   - `action` 为过去式；`result` 与 `error_reason` 取实际结果，成功时 `new_value` 为变更后的值。操作的结果无法确定时记为 `RESULT_FAILED`，`error_reason` 为 `TIMEOUT`。
   - 发布失败不改变接口返回值，记 ERROR 日志并计入指标。
   - 两条记录的 `request_id`、`resource_name` 相同，据此对应。只有「已请求」记录的操作视为结果未知：它可能没有执行，也可能已经执行。
4. **构造与授权**：服务直接构造 `AuditRecord`，经 `pkg/mq` 发布到 `audit.{svc}.{entity}.{action}`，`ce-type` 为 `iot.audit.record.created.v1`，`Nats-Msg-Id` 等于记录 ID；前后值按 ADR-0028 约定 3 脱敏。NATS 授权只给该服务自己的 `audit.{svc}.>`。
5. **初始登记清单**：

   | 服务 | 方法 | 动作 |
   |---|---|---|
   | connector | `DisconnectDeviceSession` | `disconnect_requested`、`disconnected` |
   | processor | `OpenProcessorScriptCircuit` | `open_requested`、`opened` |
   | processor | `ResetProcessorScriptCircuit` | `reset_requested`、`reset` |

   其他方法采用同一做法时须满足第 1 条的前两项，并经评审登记到日志规范 LOG-01。

```mermaid
sequenceDiagram
  autonumber
  participant U as 调用方
  participant S as 服务
  participant A as AUDIT 流
  participant R as 运行时状态
  U->>S: 写操作
  S->>S: 鉴权、校验、可提前判定的失败
  S->>A: *_requested，等待 PubAck
  alt 发布失败
    S-->>U: UNAVAILABLE，未执行
  else 已确认
    S->>R: 执行
    R-->>S: 成功、失败或超时
    S->>A: 实际结果，等待 PubAck
    S-->>U: 实际结果
  end
```

### 影响

**正面**

- 执行过的操作至少有一条审计，审计与执行结果可以对应。
- 不增加数据库、流与消费者，iam 的校验、保留期与查询不变。

**负面**

- 每次操作多两次 PubAck 往返。缓解：操作由人工发起，频率很低。
- `AUDIT` 流不可用时这些操作不可用。缓解：设备侧可以改用禁用设备达到同样的断开效果，自动熔断不依赖人工干预。
- 以下情形只留下「已请求」记录，结果未知：消息已写入但 PubAck 没有在时限内到达（操作没有执行）；执行后进程退出；结果记录发布失败。缓解：资源的当前状态可以查询；相关日志带同一 `request_id`。
- 同一次操作在审计列表中显示为两条。

### 确认方式

- 集成测试：`AUDIT` 不可用时操作不执行并返回 `UNAVAILABLE`；执行失败与超时的结果记录为 `RESULT_FAILED`；客户端在执行中断开时仍写出结果记录；两条记录的 `request_id` 与 `resource_name` 相同。
- `make smoke`：connector、processor 不能发布其他服务的 `audit.{svc}.>`。

### 复审条件

- 登记的方法会修改业务数据，或调用频率高到两次同步发布影响时延。
- 服务引入 PostgreSQL，此时改回 outbox。

## 各方案优缺点

### A 执行前后各同步发布一条

- 优点：不遗漏，结果如实，实现集中在少数方法。
- 缺点：两次往返；极端情况下结果未知，但可以识别。

### B 只在执行前发布

- 优点：一次往返。
- 缺点：执行失败、超时的操作也被记为已发生。否决理由：审计不如实。

### C 只在执行后发布

- 优点：结果准确。
- 缺点：操作已经生效而发布失败时没有任何记录，且无法撤销。否决理由：会遗漏。

### D 引入 PostgreSQL 与 outbox

- 优点：与其他服务一致。
- 缺点：操作的对象在 Valkey 与内存中，仍然不能与审计同事务；为三个低频方法给接入与处理链路增加一个有状态依赖。否决理由：代价与收益不相称，也没有得到原子性。

### E 交给有 PostgreSQL 的服务，经领域事件驱动

- 优点：审计走 outbox。
- 缺点：审计记录的是「请求已提交」，执行结果仍要另外回传；调用方失去同步结果；device、product 要承担接入层与处理层的运行时职责。否决理由：没有解决如实记录的问题，职责也不合适。

## 相关链接

- 设计：`docs/design/connector.md`、`docs/design/processor.md`
- 规范：[安全规范](../standards/security.md) SEC-120；[日志规范](../standards/logging.md) LOG-01；[NATS 消息规范](../standards/messaging-nats.md) MQ-38
- 相关 ADR：[ADR-0028 业务审计](0028-business-audit-pipeline.md)、[ADR-0032 代租户读审计](0032-apigw-delegation-read-audit.md)
- 改动记录：[0110 P2 服务设计依赖的 ADR](../0110-p2-design-adrs.md)
