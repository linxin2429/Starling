# 0231 推送专项接受注入造成的断线与限流

| 项目 | 内容 |
|---|---|
| 编号 | 0231 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [push 设计](design/push.md) 第 17.3 节，[P2 阶段验收](0184-p2-acceptance.md) 步骤 9 |

## 一、计划

### 1.1 背景与目标

推送专项的 `nats` 场景停止全部 NATS 节点 10 秒。10,000 个订阅会话都收到丢失通知并恢复推送，`IotPushRevocationMissed` 触发，推送侧的判据全部满足，但整轮被判为无效：模拟器报告 `disconnects` 与 `downlink` 两项不满足。

- `disconnects`：1014 台设备意外断开。上行不可提交时，接入节点按设计断开 MQTT 3.1.1 设备。
- `downlink`：6 条指令受到限流。恢复后客户端集中重读基线，与指令共用 `device` 的租户并发上限，`ResolveDeviceTargets` 返回 `RESOURCE_EXHAUSTED`。这类请求没有执行，调用方可以重试。

两项都是注入的必然结果，不属于推送的判据。`revoke` 场景停用一个租户，该租户的 5 万台设备全部断开且不能重连，也会因此被判为无效。

目标：不执行完整核对的场景，只接受注入必然造成的检查项不满足，其余检查项仍须满足。

### 1.2 范围

- 做：压测工具按场景登记可以不满足的模拟器检查项。
- 不做：修改平台代码、模拟器与推送侧的判据；放宽执行完整核对的场景。

### 1.3 方案要点

| 场景 | 可以不满足的检查项 | 仍须满足 |
|---|---|---|
| `nats` | `disconnects`、`downlink` | `clock`、`schedule_lag`、`records`、`online`、`load` |
| `revoke` | `disconnects`、`downlink`、`load` | `clock`、`schedule_lag`、`records`、`online` |

模拟器以“运行无效”退出时读取其报告：没有不满足的检查项，或者存在未登记的检查项，都保留原结论，并写明具体名称。`device` 等其他场景不登记任何检查项。

### 1.4 影响面

只涉及 `test/load` 的压测代码。

### 1.5 风险与回滚

登记过宽会掩盖真实问题，因此逐场景登记，并且不适用于执行完整核对的场景。回滚：还原本次提交。

### 1.6 验证方式

- 单元测试覆盖有效、只有登记项不满足、另有检查项不满足、缺少报告与其他错误。
- `make ci`；`nats` 与 `revoke` 场景重跑。

## 二、实际改动

### 2.1 变更文件清单

**新增**

- `docs/0231-push-disrupted-checks.md`：本记录。

**修改**

- `test/load/pipeline/simulator.go`、`session.go`、`fixture.go`：会话可以指定允许不满足的检查项，并据此判断模拟器的运行结论。
- `test/load/push/workload.go`、`load_e2e_test.go`：登记 `nats` 与 `revoke` 的检查项。
- `test/load/pipeline/simulator_test.go`：覆盖以上判断。

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `test/load/pipeline`、`test/load/push` 单元测试通过（`-race`）。
- 两个场景的重跑结果记录在 [P2 阶段验收](0184-p2-acceptance.md) 步骤 9。
- `make ci` 通过。

### 2.4 遗留问题与后续事项

无。
