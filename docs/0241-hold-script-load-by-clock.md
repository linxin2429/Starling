# 0241 慢脚本负载按时钟占用

| 项目 | 内容 |
|---|---|
| 编号 | 0241 |
| 日期 | 2026-12-27 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [0184](0184-p2-acceptance.md) 步骤 8、[设备 SDK 与模拟器设计](design/device-sdk.md) 第 6.6 节、[数据面契约](design/data-plane.md) 第 12.7 节 |

## 一、计划

### 1.1 背景与目标

`p2-script-slow` 要求租户 A 的脚本单条耗时 45 ms，不触发熔断。计算帧的循环次数在加压前校准，此时本机空闲。加压后 CPU 被各服务共用，同样的循环变慢，单条超过 50 ms 的上限，A 从 `slow` 阶段开始就反复超时并熔断：全程 113 次超时，约 13.8 万条被熔断拒绝，平台没有得到要求的慢脚本压力。

目标是使慢脚本的单条耗时与 CPU 快慢无关。

### 1.2 范围

- 做：目标耗时不低于 10 ms 的计算帧改为按脚本时钟占用。
- 不做：改变场景的目标耗时、比例、阶段与判据；改变 script-runner。

### 1.3 方案要点

- 帧格式不变。计算量为 32 位整数，最高位为 1 时，其余各位是占用的微秒数，脚本循环读取 `Date.now()` 到时为止；最高位为 0 时仍是循环次数。
- 10 ms 以下接近脚本时钟的 1 ms 精度，仍按校准后的循环次数计算。
- script-runner 按子进程的 CPU 时间判断单条 50 ms 的上限，按时钟占用 45 ms 时 CPU 时间不超过 45 ms，不会误触发。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无，只涉及模拟器与压测脚本 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

宿主时钟回拨时，个别帧会多占用一段时间，最多被判为一次超时。回滚代码即可。

### 1.6 验证方式

单元测试覆盖换算边界；e2e 在 script-runner 中执行新增的测试向量；重跑 `p2-script-slow`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `apps/simulator/internal/biz/load/generator.go`、`load_test.go` | `Loops` 改为 `Work`，不低于 10 ms 时换算为按时钟占用 |
| 修改 | `apps/simulator/internal/data/sdkdevice/raw.go`、`raw_test.go` | 使用 `Work` 编码触发帧 |
| 修改 | `apps/simulator/assets/raw4.js`、`vectors.json` | 脚本支持按时钟占用，新增 `busy_hold` 测试向量 |
| 修改 | `docs/design/device-sdk.md` | 第 6.6 节说明计算量的两种含义 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `go test ./assets ./internal/biz/load ./internal/data/sdkdevice ./internal/cli` 通过。
- `make ci` 通过。

### 2.4 遗留问题与后续事项

无。
