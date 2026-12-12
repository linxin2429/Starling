# 0071 spike/mqtt：修复报文标识符碰撞测试的偶发失败

| 项目 | 内容 |
|---|---|
| 编号 | 0071 |
| 日期 | 2026-12-12 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [0059](0059-pkg-listing-aip-helpers.md)（device P-D2 门禁中发现）；[ADR-0020](adr/0020-mochi-jetstream-puback-verification.md)（mochi 技术验证）；[testing](standards/testing.md) |

## 一、计划

### 1.1 背景与目标

device P-D2（0059）移到最新 main 后执行 `make test-integration` 时，`test/spike/mqtt` 的 `TestPacketIDCollision/不规避` 失败，与 P-D2 的改动无关：断言回执列表为 `["d0", "d1"]`，实际为 `["d0"]`。单独重跑通过。

原因：「不规避」分支演示的是 mochi 把设备的入站完成误当作下行确认、产生错误回执。这条回执由服务端在处理入站 PUBLISH 时异步产生，测试却在客户端 `Publish` 返回（收到 PUBACK）后立即断言回执列表；碰撞计数 `Stats().Collisions` 同样是服务端异步更新的。机器负载高时，服务端回调晚于客户端收到 PUBACK，断言就会失败。

目标是消除这两处对执行先后的依赖，被测代码与断言含义不变。

### 1.2 范围

- 做：修改 `TestPacketIDCollision` 中碰撞计数与错误回执的断言时机。
- 不做：修改 `test/spike/mqtt` 的实现代码或其他测试。

### 1.3 方案要点

- 客户端 `Publish` 返回后，先 `require.Eventually` 等待 `Stats().Collisions == 1`，再断言回执。
- 「不规避」分支先 `require.Eventually` 等待回执达到 2 条，再断言内容为 `["d0", "d1"]`。
- 「规避」分支断言「入站完成不产生回执」（仍为 `["d0"]`）保持立即断言：碰撞计数已等到，说明服务端已处理完这次入站完成。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无（只改技术验证的测试） |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

只修改测试，回滚即回退本次提交。

### 1.6 验证方式

- 在 16 个忙循环进程占满 CPU 时，修改前后的测试各以 `-race -count=100` 运行，修改前复现失败、修改后全部通过。
- `make ci` 通过。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `test/spike/mqtt/downlink_test.go` | `TestPacketIDCollision`：等待碰撞计数与错误回执后再断言 |
| 新增 | `docs/0071-spike-mqtt-fix-flaky-packetid-test.md` | 本记录 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| 修改前：16 个忙循环进程占满 CPU 时 `go test -tags integration -race -count=100 -run TestPacketIDCollision ./spike/mqtt/`（`test` 模块） | 10 次失败，均为「不规避」的错误回执断言 |
| 修改后：同样的 CPU 负载与命令 | 全部通过 |
| `make ci`（基于 main `2059e23`） | 通过（退出码 0；本次只有测试代码，变更行覆盖率门禁按「无可统计的变更语句」跳过） |
| 移到 main `64d51ca`（0059 P-D2 合入，未改动 `test/spike`）后：`go vet -tags integration ./spike/mqtt/`、`go test -tags integration -race -count=20 -run TestPacketIDCollision ./spike/mqtt/` | 通过 |

### 2.4 遗留问题与后续事项

无。
