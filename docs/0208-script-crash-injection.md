# 0208 脚本副本崩溃注入与真实退出保持一致

| 项目 | 内容 |
|---|---|
| 编号 | 0208 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [script 设计](design/script.md) 第 17 节「资源耗尽验收」、[P2 阶段验收](0184-p2-acceptance.md) 步骤 8 |

## 一、计划

### 1.1 背景与目标

`p2-script-alloc` 的 `crash` 阶段由 `test/load/scriptproxy` 扣住租户 A 的脚本请求、终止目标容器，再重置调用方的连接。两次运行都没有得到结论：

| 运行 | 现象 |
|---|---|
| `p2-script-alloc-01a2afd82e4f7636a08f93605a7af47d` | 终止 5 次后报「脚本副本注入失败」，没有保留具体错误 |
| `p2-script-alloc-01a2aff1172c762dbc0a0610f3fbf09f` | 注入 2 秒后同池两个脚本容器都已退出，直到 240 秒清理时才重新启动；processor 的池熔断一直打开，A 的熔断没有打开 |

原因：

1. `docker kill` 使用触发注入的脚本请求的 context。请求时限为 2 秒，命令在容器已终止、尚未返回时被取消，工具按失败处理，不再执行后面的重新启动。
2. 代理等控制命令返回后才重置连接。真实的进程退出时连接立即断开；等待期间请求可能先超时，调用方会按平台故障计数，而不是标记疑似的脚本版本。
3. 代理没有设置 keepalive 探测间隔的下限，以 `too_many_pings` 断开 processor 的连接（第二次运行中各出现 2 次）。脚本服务由 `pkg/grpcx` 提供，允许 10 秒以上的探测间隔。

目标：注入的故障与真实的进程退出一致，且容器总能恢复。

### 1.2 范围

- 做：控制命令不随脚本请求结束；上游连接断开时立即重置调用方；keepalive 下限与 `pkg/grpcx` 相同；注入失败时输出原始错误。
- 不做：修改脚本服务、processor 与场景的判定条件。

### 1.3 方案要点

```mermaid
sequenceDiagram
    participant P as processor
    participant X as 注入代理
    participant D as Docker
    participant S as 脚本容器
    P->>X: 租户 A 的脚本请求
    X->>D: 终止容器（不受请求时限影响）
    D->>S: SIGKILL
    S--xX: 连接断开
    X--xP: 立即重置在途连接
    D-->>X: 命令返回
    X->>D: 200 ms 后启动容器
```

控制命令在连接断开之后才报告失败时，另记一条错误事件，整轮仍判为无效。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 / API / 数据库 / 事件契约 / 配置 | 无，只改压测工具 |

### 1.5 风险与回滚

命令本身仍有 4 分钟上限，代理关闭时等待它结束。回滚本提交即可。

### 1.6 验证方式

- 单元测试：请求取消后控制命令继续执行；连接断开后立即中断调用方，之后的命令错误仍有记录。两个用例在修复前失败。
- `make ci`；重跑 `p2-script-alloc` 至 `pass`。

## 二、实际改动

### 2.1 变更文件清单

**修改**

- `test/load/scriptproxy/proxy.go`：控制命令改用不随脚本请求取消的 context；监视上游连接状态，断开时立即重置调用方，之后命令失败另记 `error` 事件；keepalive 探测间隔下限设为 10 秒，允许无在途请求时探测。
- `test/load/pipeline/proxy.go`：终止容器的命令按清理动作执行，不受场景取消影响；注入失败时输出原始错误。
- `test/load/scriptproxy/proxy_test.go`：新增 `TestControlOutlivesCaller`、`TestResetBeforeControlReturns`。

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- 两个新增用例在修复前失败，修复后以 `-race -count=20` 通过。
- `make ci` 通过。
- 重跑 `p2-script-alloc`（`p2-script-alloc-01a2b00f9db476f1ab2e1bc2e3e0db5e`）：6 次终止全部执行，每次容器都恢复；租户 A 的调用方侧熔断按预期打开，注入阶段的前置条件全部满足。该场景的后续判定未通过，由另外的记录处理。

### 2.4 遗留问题与后续事项

`p2-script-alloc` 的结论记录在 [P2 阶段验收](0184-p2-acceptance.md)。
