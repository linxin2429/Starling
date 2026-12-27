# 0221 合并推送专项的运行

| 项目 | 内容 |
|---|---|
| 编号 | 0221 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [push 设计](design/push.md) 第 17.2、17.3 节，[P2 阶段验收](0184-p2-acceptance.md) 步骤 9 |

## 一、计划

### 1.1 背景与目标

推送专项有 14 个场景，每个都单独登录 500 个用户（约 17 分钟），再带每秒 1 万条的完整负载运行 30 分钟，合计约 15 小时。其中：

- `baseline`、`adapter`、`connector` 已包含 `p2-baseline`、`p2-tdengine-outage`、`p2-connector-kill` 的完整核对。
- 滚动更新、黑洞、停止 device、重启 NATS 只检验推送的恢复，设计没有规定消息速率。
- `kill` 与 `pause` 只通过 NATS 第一个节点的监控端口数连接。三节点时副本可能连到其他节点，判断不可靠。

仓库所有者同意把单租户集中、对照、慢客户端、单租户过载 4 项的稳态由 30 分钟缩短为 10 分钟；正式基线仍为 30 分钟。

目标：不降低各项判定，把推送专项的用时缩短到约 5 小时。

### 1.2 范围

- 做：一次执行多个场景并共用登录；按场景设定负载与稳态时长；合并 `kill` 与 `pause`；跨三个节点统计 push 连接。
- 不做：修改判定阈值；修改 push 服务。

### 1.3 方案要点

| 场景 | 设备与速率 | 稳态 |
|---|---|---|
| `baseline` | 10 万台、1 万条/秒 | 30 分钟 |
| `single`、`control`、`slow`、`overload` | 同上 | 10 分钟 |
| `interrupt`（合并 `kill` 与 `pause`） | 同上 | 15 分钟 |
| `revoke` | 同上 | 10 分钟 |
| `adapter`、`connector` | 同上 | 沿用场景文件 |
| `rolling`、`blackhole`、`nats` | 1 万台、1000 条/秒 | 10 分钟 |
| `device` | 同上 | 15 分钟 |

- **小规模场景**：设备数与速率同为十分之一，每台设备的上报频率不变，1 万个连接仍共收到每秒 2 万帧。
- **登录**：每个场景开始前各会话换一次令牌，清零上一场景的计数，并使到期前的换令牌落在 10 分钟的窗口内。`revoke` 使会话失效，之后重新登录。
- **副本**：每个场景启动新的 push 副本，结束后停止，关闭原因等计数从零开始。
- **`interrupt`**：先杀死副本 0 并重新启动，此时全部客户端都在副本 1 上，再暂停副本 1，影响全部 1 万个连接。
- **连接数**：以 NATS 系统账号向三个节点查询。
- **稳态时长**：`RunObserved` 与 `StartSession` 增加参数，只对基线生效；每分钟发送量的核对随时长调整。

### 1.4 影响面

只涉及 `test/load`、`test/chaos/push` 与相关文档。

### 1.5 风险与回滚

`baseline` 比单独的 `p2-baseline` 多出 1 万个推送连接的负载。因此不达标时，单独运行 `p2-baseline` 区分原因。回滚本提交即可恢复原工具。

### 1.6 验证方式

单元测试、`go vet -tags e2e`、`make ci`；在压测环境执行全部场景。

## 二、实际改动

### 2.1 变更文件清单

**修改**

- `test/load/push/workload.go`：按场景登记负载、稳态时长、副本数与是否核对主链路。
- `test/load/push/load_e2e_test.go`、`steady_e2e_test.go`、`transport.go`：依次执行多个场景，共用登录，逐场景启停副本。
- `test/load/push/faults_e2e_test.go`、`report.go`、`test/chaos/push/fault.go`：合并 `kill` 与 `pause`，按副本指定故障，跨节点统计连接。
- `test/load/push/run.sh`、`ports.sh`：接受多个场景名。
- `test/load/pipeline/orchestrate.go`、`session.go`、`scenario.go`、`report.go`：基线可指定稳态时长。
- `test/load/data/data_e2e_test.go`：适配新参数。
- 单元测试：`workload_test.go`、`observe_test.go`、`ports_test.go`、`scenario_test.go`、`fault_test.go`。
- 文档：`docs/design/push.md` 第 17.2 节，`docs/ops/local-environment.md` 第 13 节。

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- 单元测试与 `go vet -tags e2e` 通过。
- `make ci` 通过。
- 各场景的执行结果记录在 [P2 阶段验收](0184-p2-acceptance.md) 步骤 9。

### 2.4 遗留问题与后续事项

无。
