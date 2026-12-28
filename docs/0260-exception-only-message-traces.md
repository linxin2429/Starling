# 0260 报文追踪默认只记录异常结果

| 项目 | 内容 |
|---|---|
| 编号 | 0260 |
| 日期 | 2026-12-28 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [ADR-0054](adr/0054-exception-only-message-traces.md)、[ADR-0047](adr/0047-batched-message-traces.md)、[数据面契约](design/data-plane.md) D13、[processor 设计](design/processor.md) §6.6 |

## 一、计划

### 1.1 背景与目标

每条上行都在 `msg_log` 留下一行追踪，约占 TDengine 稳态写入行数的一半，其中绝大多数是成功结果，数据本身已经能说明处理成功。目标是默认只记录失败、部分丢弃、重复与模拟报文，产品开启调试时记录全部。

### 1.2 范围

- 做：
  - processor 按 ADR-0054 约定 1 判定是否产生追踪。
  - 压测核对工具不再依赖成功追踪。
  - 端到端用例区分默认产品与开启调试的产品。
  - 同步 proto 注释、OpenAPI、设计与规范。
- 不做：
  - 不改消息体、表结构、TRACE 的容量与消费者参数。
  - 不改连接追踪、`payload` 的填写条件与 OpenTelemetry 采样。
  - 不新增配置项，不清理已写入的 `msg_log`（15 天后自动过期）。

### 1.3 方案要点

判定在 processor 的 `biz` 层，紧邻生成追踪的位置：命中自身去重记录的不产生；其余在产品开启调试、模拟报文、`code` 不是 200、`reason` 非空、`dropped` 非空或重复时产生。

查找成功追踪的使用方按下表调整：

| 使用方 | 原做法 | 调整 |
|---|---|---|
| 在线调试注入 | 按 mid 查追踪得到结果 | 不变，模拟报文始终记录 |
| 模拟器抽样核对 | 按报文 `id` 找成功追踪，由 mid 推出事件 | 按时间戳核对属性与事件，并断言样本没有异常追踪 |
| 模拟器缺失定位 | 由成功追踪判断“没有写入”或“没有进入 processor” | 有异常追踪时报告“处理失败”；没有时说明两种可能 |
| data-api 全链路查询 | 报文、事件、指令互相关联 | 逻辑不变，已支持没有报文记录的情况；接口说明写明语义 |
| 端到端用例 | 断言默认产品的成功追踪 | 需要成功追踪的用例开启调试，另增默认产品的用例 |

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | processor 少产生追踪；data-writer 少写 `msg_log`；data-api 代码不变 |
| API / proto | 只改注释。`ListMessageLogs`、`GetMessageTrace` 默认查不到成功的报文，`runtime.debug_enabled` 同时控制是否记录成功报文 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 消息体不变，TRACE 中的报文追踪减少 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

- 成功的属性上报默认不能按 mid 查到。需要时开启产品调试，生效时间取决于产品配置缓存的失效（通常数秒，最长约 5 分钟）。
- 回滚时还原 processor 的判定即可，没有数据迁移。

### 1.6 验证方式

- processor 单元测试与集成测试；模拟器核对的单元测试与集成测试；data 全链路查询的单元测试。
- `make ci`，以及涉及模块的集成测试。
- 端到端用例需要全栈环境，条件不具备时只做编译与静态检查，并在结果中说明。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/adr/0054-exception-only-message-traces.md` | 报文追踪的产生条件与查询语义，部分取代 ADR-0047 |
| 新增 | `docs/0260-exception-only-message-traces.md` | 本记录 |
| 新增 | `test/e2e/data_message_log_test.go` | 默认产品：成功的报文没有报文日志，异常的有，两者的全链路查询结果 |
| 修改 | `services/processor/internal/biz/{reply,dedup}.go` | `needsTrace` 判定是否留下追踪；不留的报文不再构造 `MessageTrace` |
| 修改 | `services/processor/internal/biz/*_test.go`、`internal/data/fuzz_test.go` | 逐项覆盖产生条件与都不成立的情形；重投不补记；需要成功追踪的用例开启调试 |
| 修改 | `services/processor/server/*_integration_test.go` | 以异常报文的追踪为屏障，断言成功的报文没有进入 TRACE；其余用例改看事件，或使用开启调试的产品 |
| 修改 | `services/data/internal/biz/trace/`、`internal/data/tdengine/query*_integration_test.go`、`internal/service/query_log.go` | 查询逻辑不变，补没有报文记录时的单元与集成用例，更新注释 |
| 修改 | `apps/simulator/internal/biz/verify/`、`internal/data/tdengine/reader.go`、`internal/cli/verify_integration_test.go` | 抽样按时间戳核对属性与事件，并断言样本没有非重复的异常追踪 |
| 修改 | `test/e2e/{connector_interop,data_query,data_replay,device_sdk,processor}_test.go` | 需要成功追踪的用例使用开启调试的产品 |
| 修改 | `api/proto/iot/{data,event,product}/v1/*.proto`、`api/gen/**`、`docs/api/error-codes.md` | 只改注释与由注释生成的内容 |
| 修改 | `docs/architecture/platform-design.md`、`docs/design/`、`docs/standards/`、`docs/ops/load-test.md`、`docs/adr/README.md`、`CHANGELOG.md` | 同步产生条件、查询语义、核对方法与容量说明 |

### 2.2 与计划的偏差

- **data 的集成测试**：计划只有单元测试。没有报文记录时的结果取决于实际查询，因此增加了 TDengine 集成用例。
- **按租户的消息数**：processor 设计原写明 P2 由 `msg_log` 聚合得到。没有代码使用这一做法，成功报文不再记录后它也不成立，改为随 P4 的按租户用量统计提供。
- **补报的历史事件**：事件时间不在 mid 时刻附近时，按 mid 查不到，返回 `MESSAGE_TRACE_NOT_FOUND`，应使用 `ListEventLogs`。原来由成功追踪提供的 mid 与设备的对应关系不再存在，已写入 ADR-0054 约定 5 与接口说明。

### 2.3 验证结果

本机连不上 `buf.build` 与 Docker Hub，`make ci` 不能原样执行，因此逐项运行它的组成部分：

| 检查 | 结果 |
|---|---|
| `make test lint-go lint-arch lint-ci lint-tidy lint-sql lint-docker test-third-party test-scripts secrets`（`-j4`） | 全部通过，golangci-lint 0 问题 |
| `lint-proto`、`lint-breaking` 的等价检查 | 远端依赖换成 GitHub 与模块缓存中的同名 proto 后，buf lint、format、breaking（对比 `main`）、api-linter 与错误码检查通过。用同一方法生成未修改的 proto，结果与已提交的 `api/gen` 逐字节相同 |
| `docs-lint` | markdownlint 609 个文件 0 问题，命名检查通过；Mermaid 改用脚本自带的 npx 方式与本机 Chrome，542 个图全部通过 |
| `make cover-check`、`make cover-diff` | 通过 |
| 集成测试（`-race -tags integration`） | `services/processor`、`services/data`、`apps/simulator` 全部通过。镜像取自公司内部仓库，标签与仓库固定的版本相同，没有与 Docker Hub 比对 digest |
| `TestLongScriptOutage`（`chaos` 标签，647 秒） | 通过 |
| `test/e2e`、`test/load`、`test/chaos` | 编译与静态检查通过，没有实际运行 |

**用例有效性**：把判定恢复为全部记录时，4 种成功报文的用例与集成断言失败；改为全部不记录时，六个产生条件的用例全部失败；去掉“命中自身去重记录”的检查时，重投用例失败。

TDengine 写入量对比：单节点 `tdengine/tsdb:3.4.3.9` 容器，1 万台设备各上报 40 条、每条 10 个 DOUBLE 属性，经 data-writer 的规划与参数绑定路径写入，每批 1000 条。“只记异常”按约 1% 的报文有追踪计算。两种模式数据相同，各测两轮（第二轮顺序相反）：

| 指标 | 每条上行一条追踪 | 只记异常 | 变化 |
|---|---|---|---|
| 写入行数 | 800000 | 404070 | −49% |
| 容器 CPU 时间 | 12.6 s、12.3 s | 6.3 s、5.9 s | 约 −51% |
| taosd 写盘字节 | 299.1 MiB、298.6 MiB | 119.2 MiB、119.1 MiB | −60% |
| vnode 目录增长 | 240.7 MiB、240.6 MiB | 112.6 MiB、112.6 MiB | −53% |
| 写完全部数据的耗时 | 10.8 s、10.9 s | 6.1 s、5.1 s | 约 −48% |

上表包含两种模式都要写入的 40 万行属性，去掉全部追踪时写入行数也只能减少 50%。按库拆开（第一轮）：

| 指标 | 每条上行一条追踪 | 只记异常 | 变化 |
|---|---|---|---|
| 属性行数 | 400000 | 400000 | 不变 |
| 追踪行数 | 400000 | 4070 | −99% |
| 属性库 `iot_d90` 的 vnode 目录 | 93.3 MiB | 93.4 MiB | 不变 |
| 追踪库 `iot_trace` 的 vnode 目录 | 148.1 MiB | 19.9 MiB | −87% |

两种模式的写入调用都是 800 次：只记异常时每批约 10 行，没有合并成大批次，CPU 的降幅因此偏保守。

这是单机组件级测量，不含 NATS、processor 与多副本，只说明 TDengine 一侧的相对变化。没有在 10 万连接的压测环境中复测。

### 2.4 遗留问题与后续事项

- **端到端用例没有实际运行**：本机没有全栈环境，`test/e2e` 只通过了编译与静态检查，用例全部跳过。须在 `ci-e2e` 或本地全栈中运行，重点是新增的 `TestAbnormalMessageLogsOverGateway`。
- **压测没有运行**：下次执行 `p2-baseline` 时比较 `msg_log` 行数与 TDengine 的 CPU，并确认新的抽样核对方法在满负载下成立。
- **压测核对能力的变化**：
  - 默认产品缺少数据时，不能再区分报文没有进入 processor、数据没有写入与追踪丢失，须对照 processor 指标和 UPLINK、EVENTS 的消费进度。
  - 追踪丢失时，“样本没有异常追踪”不能证明处理正常，结论以属性与事件的落库结果为准。
  - 压测不再顺带验证成功报文的 `msg_log` 链路与事件 mid 的派生，两者由 processor 与 data 的测试覆盖。
- **应答编码失败可能没有追踪**：编码因平台故障转存、补编码时又失败的报文不留追踪（ADR-0054 约定 1）。它的事件已经发布，设备仍会收到 JSON 应答，因此没有为它增加补记。
- **P3 待决**：规则没有触发时，没有规则执行记录，也就取不到输入的 mid。P3 设计目前写明先开启产品调试再复现。是否为规则执行记录增加“设备与时间”的查询，在 P3 实现前决定。
