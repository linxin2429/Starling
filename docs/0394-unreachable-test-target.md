# 0394 用不会被监听的端口模拟不可达地址

| 项目 | 内容 |
|---|---|
| 编号 | 0394 |
| 日期 | 2027-01-01 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [0392](0392-flaky-load-tests.md)、TEST-03 |

## 一、计划

### 1.1 背景与目标

`make ci` 中 `test/spike/mqtt` 的 `TestFaultProxyUnreachableTarget` 失败一次，预期读取报错，实际读到了数据。该用例先监听一个随机端口，再立即关闭，把这个地址当作不可达目标。端口释放后，并行运行的其他用例可能马上占用它，代理因此连上了别人的服务。

目标是让「不可达」不依赖端口是否恰好空闲。

### 1.2 范围

- 做：修复该用例，以及 `services/apigw` 中用同样写法模拟 Valkey、NATS 不可达的用例。
- 不做：不改业务代码。取空闲端口后由自己监听的用例用途不同，保持原样。

### 1.3 方案要点

改用 `127.0.0.1:1`。这是特权端口，随机分配不会用到它，仓库中 product 等服务的用例已经这样写。

### 1.4 影响面

只影响测试代码。

### 1.5 风险与回滚

无运行时风险，还原提交即可。

### 1.6 验证方式

在旧用例释放端口之后，由另一个服务占用同一端口并发送数据，确认出现与 CI 相同的失败。再运行修改后的用例。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `test/spike/mqtt/faultproxy_test.go` | 目标改为 `127.0.0.1:1` |
| 修改 | `services/apigw/internal/data/accesskey_cache_test.go`、`state_valkey_integration_test.go` | 不可达的 Valkey 地址改为 `127.0.0.1:1` |
| 修改 | `services/apigw/server/*_integration_test.go` | 新增常量 `unreachableAddr`。压测用例取空闲端口的函数改名为 `freeAddr`，移到使用它的文件 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- 旧用例在端口被重新占用时 3 次全部失败，错误与 CI 中一致，都是「An error is expected but got nil」。
- 修改后 `TestFaultProxyUnreachableTarget` 以 `-race` 重复 20 次通过，apigw 受影响的 6 个用例通过，`integration` 与 `load` 标签下编译检查通过。
- 全仓集成和 `make ci` 与同批的 0383～0386 一起执行，结果见 [0386](0386-connector-lease.md)。

### 2.4 遗留问题与后续事项

无。
