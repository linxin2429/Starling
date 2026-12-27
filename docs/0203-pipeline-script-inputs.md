# 0203 提前送入同批脚本输入

| 项目 | 内容 |
|---|---|
| 编号 | 0203 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [吞吐分析与优化](0196-data-plane-throughput-optimization.md) §2.10、[ADR-0048](adr/0048-pipelined-script-inputs.md)、[script 设计](design/script.md) §6.2 |

## 一、计划

### 1.1 背景与目标

script-runner 的服务进程与执行子进程一问一答，一批 16 条输入要往返 17 次。压测中工作设备的 CPU 接近用满，每次唤醒进程都要排队几毫秒，一批只用约 16 毫秒 CPU 的调用耗时 60～100 毫秒。processor 的租户名额因此被长时间占用，等待超过 200 毫秒后进入旁路，消息转存并补处理，拉高处理时延的 P99。

目标：一批的耗时接近脚本自身的 CPU 时间；逐条执行、逐条限时、准确归因与每条新运行时都不变。

### 1.2 范围

- 做：一条输入成功后，把同批随后的输入一次写入管道；子进程按次序逐条执行并返回。
- 不做：帧格式、`iot.script.v1`、时限与内存上限、子进程数量、调用方的名额与旁路规则。

### 1.3 方案要点

决策与否决的方案见 ADR-0048。

- `biz.Session.Run` 增加参数 `next`，即同批随后的输入。会话在一条输入成功且没有提前送入的输入时，从 `next` 中取前若干条（最多 16 条、64 KiB）一次写入管道。
- 一个协程负责写入与依次读取结果，结果通道容得下全部结果；`Run` 按次序取回，已到达的直接返回，否则按单条时限等待。
- 子进程的请求队列容量改为 16，读循环不会停在队列上，始终能发现管道关闭；标准输入改为带缓冲读取，减少系统调用。
- 子进程退出时先读完管道再判定：已写出的结果有效，第一条没有结果的输入承担失败。
- 批次结束时仍有没取回的结果，按批末更换处理。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | script |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

- 归因错误会把超时算到正常输入上。单元测试覆盖中间一条超时、内存超限与结果写出后退出；容器内的失控脚本向量重新执行。
- 父进程退出时子进程仍在执行且队列排满。向量测试核对子进程在 1 秒内退出。
- 回滚：退回上一版本。父子进程来自同一可执行文件，没有版本兼容问题。

### 1.6 验证方式

- `services/script` 的单元测试（`-race`）、容器内执行向量测试与 `server` 集成测试。
- `BenchmarkBatch` 比较 16 条输入逐条往返与提前送入的耗时。
- 压测比较脚本调用时延、转存量与处理 P99，结果写入 0196。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/script/internal/data/executor/stream.go` | 一次写入同批后续输入，按次序取回结果 |
| 新增 | `services/script/internal/data/frame/ahead.go` | 提前送入的条数与大小上限 |
| 修改 | `services/script/internal/data/executor/session.go`、`exchange.go`、`pool.go` | 成功后提前送入；子进程退出时先读完管道再归因；提前结束的批次更换子进程 |
| 修改 | `services/script/internal/data/sandbox/worker.go` | 请求队列容量 16，标准输入带缓冲读取 |
| 修改 | `services/script/internal/biz/script.go`、`execute.go` | `Session.Run` 增加同批随后的输入 |
| 新增 | `services/script/internal/data/executor/stream_test.go`、`services/script/internal/data/frame/ahead_test.go` | 次序、超时与退出的归因、提前结束、取消、上限，以及 `BenchmarkBatch` |
| 修改 | `services/script/internal/data/executor/pool_test.go`、`vectors_test.go`、`services/script/internal/biz/execute_test.go` | 适配新参数；队列排满时子进程仍能发现管道关闭 |
| 新增 | `docs/adr/0048-pipelined-script-inputs.md` | 部分取代 ADR-0042 约定 4 |
| 修改 | `docs/adr/README.md`、`docs/design/script.md` | ADR 索引；通信、归因、指标说明与测试清单 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `make ci BASE=feat/p2` 通过；执行器测试以竞态检查重复 3 次通过。
- 容器内失控脚本向量与 `services/script/server` 集成测试通过。
- `BenchmarkBatch`（16 条，机器空闲）：每批由 5.5 毫秒降到 3.4 毫秒。
- 压测（0196 §2.11）：处理器编码阶段的平均耗时由 43～50 毫秒降到 16～33 毫秒，单次脚本调用平均约 10 毫秒。

### 2.4 遗留问题与后续事项

- 旁路在依赖停顿后的追赶中仍会触发，原因不在脚本执行，由 0196 继续分析。
