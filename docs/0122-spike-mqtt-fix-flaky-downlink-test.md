# 0122 spike/mqtt：修复下行回执测试的偶发失败

| 项目 | 内容 |
|---|---|
| 编号 | 0122 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [0121](0121-patch-update-mask.md)（完整检查中发现）；[0071](0071-spike-mqtt-fix-flaky-packetid-test.md)（同一个包的同类问题）；[testing](standards/testing.md) |

## 一、计划

### 1.1 背景与目标

执行 `make ci` 时，`test/spike/mqtt` 的 `TestDownlinkResults` 失败，与当时的改动无关：对已连接、未订阅的设备下发，期望 `NOT_SUBSCRIBED`，实际为 `NO_SESSION`。

原因：服务端在发出 CONNACK 之后才由 `OnSessionEstablished` 把会话标记为已建立，`Deliver` 只使用已建立的会话。测试在客户端收到 CONNACK 后立即下发，机器负载高时先于标记执行。

目标是消除测试对这一先后的依赖，被测代码与断言含义不变。

### 1.2 范围

- 做：`TestDownlinkResults` 先等待会话建立，再断言 `NOT_SUBSCRIBED`。
- 不做：修改 `test/spike/mqtt` 的实现代码。其他用例在下发之前先完成订阅，订阅报文在会话建立之后才被处理，不受影响。

### 1.3 方案要点

以 `require.Eventually` 等待 `sessions.latest` 返回该设备的会话。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务、API / proto、数据库 / 迁移、事件契约、配置 / 部署 | 无，只改技术验证的测试 |

### 1.5 风险与回滚

只修改测试，回滚即回退本次提交。

### 1.6 验证方式

- 以两倍 CPU 核数的忙循环进程占满 CPU，修改前后以 `-race` 重复运行该用例，修改前复现失败，修改后全部通过。
- `make ci` 通过。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `test/spike/mqtt/downlink_test.go` | `TestDownlinkResults`：等待会话建立后再断言 |
| 新增 | `docs/0122-spike-mqtt-fix-flaky-downlink-test.md` | 本记录 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

| 检查 | 结果 |
|---|---|
| 修改前，32 个忙循环进程占满 16 核时运行 100 次 | 失败 6 次 |
| 修改后，同样的负载运行 200 次 | 全部通过 |
| `make ci` | 2026-12-24 通过，包括 lint、docs-lint、单元测试、覆盖率门禁与密钥扫描 |

### 2.4 遗留问题与后续事项

修改后以同样的负载重复运行整个包：10 次中有 1 次失败，没有保留失败用例的名称；随后的 25 次全部通过。这处偶发失败没有定位，再次出现时按输出中的用例名处理。
