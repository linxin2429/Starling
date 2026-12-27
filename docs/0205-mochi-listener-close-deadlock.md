# 0205 修复 mochi 关闭监听器时的死锁

| 项目 | 内容 |
|---|---|
| 编号 | 0205 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [ADR-0020](adr/0020-mochi-jetstream-puback-verification.md) 约定 6、[P2 阶段验收](0184-p2-acceptance.md) 步骤 1 |

## 一、计划

### 1.1 背景与目标

`make test-integration` 中模拟器的 `TestDecodeFailureBeforePuback` 卡住，10 分钟后超时。协程栈显示 mochi 的两个协程互相等待：

- 关闭监听器的协程在 `Clients.GetByListener` 中持有读锁，又调用 `Len` 再次获取读锁。
- 一条连接恰好断开，`Clients.Delete` 在两次读锁之间开始等待写锁。`sync.RWMutex` 有写锁在等待时，不再放行新的读锁。

这是上游 v2.7.9 的缺陷，触发需要关闭监听器与连接断开同时发生，因此只偶尔出现。connector 使用自己的监听器，没有在 mochi 上注册监听器，不会执行这段代码；受影响的是使用 mochi 自带监听器的测试代理。

目标：关闭监听器不再与连接断开互相等待。

### 1.2 范围

- 做：`GetByListener` 不再重复获取读锁；增加回归测试；登记到 fork 的补丁清单。
- 不做：mochi 的其他加锁方式。已核对 `clients.go`、`inflight.go`、`listeners.go` 中取得读锁的方法，没有其他重复获取。

### 1.3 方案要点

持有读锁时直接用 `len(cl.internal)` 作为切片容量。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无，connector 不经过这段代码 |
| API / 数据库 / 事件契约 / 配置 | 无 |

### 1.5 风险与回滚

只改变预分配容量的取值方式，结果不变。回滚本提交即可。

### 1.6 验证方式

- 回归测试在修复前稳定失败、修复后通过。
- `make test-third-party`；重跑模拟器的集成测试与完整的 `make test-integration`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `third_party/mochi-mqtt/clients.go` | `GetByListener` 直接读取客户端表的长度 |
| 修改 | `third_party/mochi-mqtt/clients_test.go` | 查询与删除并发执行的回归测试 |
| 修改 | `third_party/mochi-mqtt/README.md` | 补丁清单 |
| 修改 | `lefthook.yml` | 提交钩子的格式检查排除 `third_party/` |

### 2.2 与计划的偏差

增加了提交钩子的修改：钩子对 fork 的上游源码执行 `gofumpt`，与 AGENTS.md §3.1「fork 不在格式检查之内」不符，会拦下对 fork 的任何提交。`make ci` 的格式检查本来就不含 fork。

### 2.3 验证结果

- 回归测试在修复前执行 3 次全部因互相等待而失败；修复后以竞态检查重复 20 次通过。
- 模拟器的 `sdkdevice` 与 `cli` 集成测试以竞态检查重复 3 次通过。
- `make ci BASE=feat/p2` 通过，其中包含 `make test-third-party`。
- 完整的 `make test-integration` 通过：217 个包，没有失败，用时约 25 分钟。

### 2.4 遗留问题与后续事项

按 ADR-0020 约定 6 评估向上游反馈，与其他补丁一并处理。
