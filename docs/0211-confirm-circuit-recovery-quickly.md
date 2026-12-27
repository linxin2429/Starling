# 0211 依赖恢复后尽快关闭熔断

| 项目 | 内容 |
|---|---|
| 编号 | 0211 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [processor 设计](design/processor.md) 第 7.1 节，[P2 数据面共享契约](design/data-plane.md) 第 12.7、16.8 节，[P2 阶段验收](0184-p2-acceptance.md) 步骤 8 |

## 一、计划

### 1.1 背景与目标

共享契约第 12.7 节要求：脚本服务进程崩溃的注入停止后，同池其他租户的成功率在 60 秒内恢复到 100%。`p2-script-alloc-01a2b00f9db476f1ab2e1bc2e3e0db5e` 中，B 租户在停止注入后 48 秒恢复，接近上限。

脚本池熔断打开后以健康检查探测，失败时间隔翻倍，上限 30 秒；连续 3 次成功后关闭。三次确认都使用退避后的间隔，因此恢复耗时约为间隔的 3 倍：

| 退避后的间隔 | 依赖恢复到熔断关闭（最长） |
|---:|---:|
| 2 秒 | 6 秒 |
| 16 秒（本次运行） | 48 秒 |
| 30 秒（上限） | 90 秒 |

故障持续约 1 分钟以上，间隔就会达到上限，恢复不可能在 60 秒内完成。processor 的 product、EVENTS、SCRIPT_RETRY 熔断使用同样的探测循环，有同样的问题，恢复期间全部上行或对应的重试停止处理。

目标：依赖恢复后，熔断在 60 秒内关闭。

### 1.2 范围

- 做：`pkg/scriptclient` 的脚本池熔断与 processor 的后台探测熔断，首次探测成功后改用初始间隔确认。
- 不做：改变打开条件、退避上限、确认次数与观察期；改变放行真实调用的 scheduler、Valkey 熔断。

### 1.3 方案要点

```mermaid
stateDiagram-v2
  state "打开，按退避间隔探测" as Open
  state "确认，按初始间隔探测" as Confirm
  state "关闭，观察 60 秒" as Watch
  Open --> Open : 失败，间隔翻倍（上限 30 秒）
  Open --> Confirm : 成功
  Confirm --> Open : 失败，间隔接着翻倍
  Confirm --> Watch : 连续 3 次成功
  Watch --> Open : 第一次故障，间隔接着翻倍
```

- 退避用来减少对故障依赖的探测；依赖已经应答后，等待更久不会增加判断依据。
- 退避后的间隔保留到观察期，反复崩溃的依赖仍按翻倍后的间隔等待，开合频率受限。
- 恢复耗时上限：脚本池 30 + 2 × 2 = 34 秒，流与 product 30 + 2 × 5 = 40 秒。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | processor |
| API / 数据库 / 事件契约 / 配置 / 部署 | 无 |

### 1.5 风险与回滚

反复崩溃的依赖每次开合周期最短由 90 秒缩短到约 34 秒。触发重新打开的消息不消耗投递次数，不会因此进入死信。回滚镜像即可。

### 1.6 验证方式

- 单元测试：退避到上限后恢复，两次确认使用初始间隔；确认期间失败时接着退避；观察期内重新打开时接着退避。
- `make ci`；processor 集成测试；重跑 `p2-script-alloc`。

## 二、实际改动

### 2.1 变更文件清单

**修改**

- `pkg/scriptclient/pool.go`：脚本池熔断的健康检查首次成功后，按 `ProbeInterval` 确认；失败时恢复退避间隔并翻倍。
- `services/processor/internal/data/circuit.go`：product、EVENTS、SCRIPT_RETRY 熔断的后台探测采用相同规则。
- `pkg/scriptclient/pool_test.go`、`services/processor/internal/data/circuit_test.go`：`TestPoolRecovery`、`TestCircuitWatch` 改为核对新的确认间隔、确认失败后的退避与观察期内重新打开的间隔。
- `docs/design/processor.md` 第 7.1 节、`docs/design/data-plane.md` 第 16.8 节：写明确认间隔与恢复耗时上限。

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `TestPoolRecovery`、`TestCircuitWatch` 以 `-race -count=20` 通过。
- `make ci` 通过。
- processor 集成测试 `go test -tags integration -race -count=1 ./...` 通过。
- `p2-script-alloc` 与其他修复一起重跑，结果记录在 [P2 阶段验收](0184-p2-acceptance.md) 步骤 8。

### 2.4 遗留问题与后续事项

无。
