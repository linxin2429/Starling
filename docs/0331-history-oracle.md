# 0331 逐点核对规则历史采样

| 项目 | 内容 |
|---|---|
| 编号 | 0331 |
| 日期 | 2026-12-30 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [0315](0315-history-rule.md)、[数据面设计第 8.5 节](design/p4-dataplane.md#85-rule-eval-的前置修改)、[测试规范](standards/testing.md) TEST-33 |

## 一、计划

### 1.1 背景与目标

`FuzzHistoryReport` 对合法输入只核对总数。属性、时间和值发生错配时，数量仍可能正确。目标是在普通单测阶段就用固定语料发现这些错误，并让 fuzz 持续验证同一要求。

### 1.2 范围

补强 rule 的属性上报解析测试。保留重复点、实时上报和非法输入的断言，核对业务层现有分组回归。不改变生产逻辑、协议、测试门槛或运行入口。

### 1.3 方案要点

用输入样本独立确定每个点的属性、采样时刻、值和实时资格。核对首点和其余采样的完整性，覆盖不同属性交错、时间乱序和同毫秒边界。这里只测试现有的确定性映射，无新增状态转换或并发行为，沿用 0315 的历史输入模型。

### 1.4 影响面

仅影响 rule 的测试及本记录，无接口、消息、存储或部署调整。

### 1.5 风险与回滚

避免把未约定的内部遍历顺序变为约束。限制单次输入与校验成本。可独立撤回本次测试改动。

### 1.6 验证方式

在临时副本注入保持总数的错误，对比旧测试与新增断言。恢复真实实现后执行带竞态检查的回归、短时 fuzz 和完整 `make ci`，核对用例实际执行及失败原因。

## 二、实际改动

### 2.1 变更文件

修改 [consumer_test.go](../services/rule/internal/service/workflow/consumer_test.go) 中两个已有用例。

- `FuzzHistoryReport` 用每个整数点的值记录输入序号。首个采样按属性名核对，后续采样按序号核对完整路径、值、纳秒精度的采样时间、模型版本、完整性和资格。仍核对总数，插入重复点后即使序号相同也不能通过。固定输入增加两种属性交错乱序补传、不同属性同毫秒实时上报，以及同包一点迟到、另一点恰好合格的两种顺序。
- `TestHistoryReport` 核对结构属性的根路径和数组内的完整字段路径，以及两者各自的值。

### 2.2 与计划的偏差

业务层原有 `TestHistoryRecovery` 和 `TestHistoryGroupsByProtocolMillisecond` 已核对按毫秒分组、按时间升序提交和失败重投，本次只修改解析层测试。

独立初审指出初稿的实时输入接收时间为零，未来时间检查会掩盖忽略逐点资格的错误。按 [ADR-0053](adr/0053-p3-ingest-evidence.md) 与 [P3 运维设计](design/p3-operations.md) 补充接收时间和混合资格。模拟一分钟产品阈值，接收时刻为基准时刻加 60 秒又 1 毫秒，偏移 0 毫秒的点已超限，偏移 1 毫秒的点恰好合格。补传仍全部不合格。

### 2.3 验证结果

基线 `517227f3`，Go 1.27.5，`GOMAXPROCS=3`。在工作树 `tmp/` 中复制 `device.go`，每次单独改动一处行为。使用 `go test -race -trimpath -shuffle=482737 -count=1 -overlay=<映射文件> -v ./services/rule/internal/service/workflow` 对照整个包，旧版额外映射回原 `consumer_test.go`。同一变异的两轮使用同一份生产文件副本。

| 变异或对照 | 原测试 | 新测试 |
|---|---|---|
| 前两个额外采样只交换值 | 通过 | `TestHistoryReport` 与 `FuzzHistoryReport` 失败 |
| 后续采样沿用首点的值 | 通过 | `FuzzHistoryReport` 失败 |
| 采样时间提前截断到毫秒 | 通过 | `FuzzHistoryReport` 失败 |
| 后续采样只写属性名，省去嵌套路径 | 通过 | `TestHistoryReport` 失败 |
| 将补传首点标为可触发实时规则 | 通过 | `FuzzHistoryReport` 失败 |
| 忽略实时点自身的 `rule_eligible` | 通过 | `FuzzHistoryReport` 三组实时种子失败 |
| 实时上报所有点沿用首点资格 | 通过 | `FuzzHistoryReport` 两组混合资格种子失败 |
| 倒序存放额外采样，保持每个采样内容不变 | 通过 | 通过 |

初次同时启用 `-coverprofile` 和 `-overlay`，生成的语句块仍对应原文件，新断言未拦住变异。上表仅使用去掉覆盖率采集后重做的对照。七处变异均保持点数，表中每个 fuzz 失败都能用固定种子复现。两项实时资格变异在初稿上也都未被发现，补充混合资格后能稳定拦截。

去掉全部映射，用 `-race -trimpath -shuffle=on -count=1 -covermode=atomic` 复测 service 和 biz 的两个 workflow 包，均通过。核对解析层七组 fuzz 种子和业务层五个 `TestHistory*` 用例全部执行。语句覆盖率分别为 84.7% 和 81.4%，与修改前一致。

运行 `go test -race -trimpath -run='^$' -fuzz='^FuzzHistoryReport$' -fuzztime=30s -parallel=2 ./services/rule/internal/service/workflow`，初审修改后执行 4,717 次，通过。

独立复审通过。复核了混合资格的两种顺序、迟到一毫秒与恰好合格的边界，以及全不合格、补传和同毫秒重复点的原有断言。

在 `4e2ae23c` 上执行 `make test-focus BASE=HEAD`，自动选中 services/rule/internal/service/workflow，竞态与乱序回归通过。仓库所有者指定本批只在最后一轮执行全仓测试。本主题提交前做定向复验，全仓集成与完整 CI 在合入主干前统一验证，结果归入 0336。

### 2.4 遗留问题与后续事项

本次验证解析到业务输入的映射，规则执行和持久化仍由业务层与集成场景覆盖。
