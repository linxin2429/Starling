# 0334 验证规则编译时的字段契约

| 项目 | 内容 |
|---|---|
| 编号 | 0334 |
| 日期 | 2026-12-30 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [规则运行时](design/rule-runtime.md)、[0309](0309-rule-enhancements.md)、[测试规范](standards/testing.md) |

## 一、计划

### 1.1 背景与目标

规则编译时，前驱节点的输出和读取别名、动作输入和目标契约必须相容。仅运行兼容的例子无法证明编译器会拒绝类型或单位错配。通过临时移除检查，找出已有测试放过的错误。

### 1.2 范围

仅调整 `pkg/ruleengine` 的编译测试。沿用现有的规则格式、诊断和门禁，不修改编译器、业务服务和依赖。

### 1.3 方案要点

从公开编译入口构造相容的定义，每次只改变一个契约条件。验证相容时产生计划，错配时拒绝计划并给出相应位置及原因。这里只验证确定性的字段匹配，没有新增状态转换或并发协议，无需新增 TLA+ 模型。

### 1.4 影响面

只影响单元测试和本记录。服务、API、数据库、事件契约、配置及部署不变。

### 1.5 风险与回滚

其他语法错误也可能令编译失败，需以相容对照和诊断定位排除干扰。临时变异仅用于实验，不进入源码或提交。撤回测试即可回滚。

### 1.6 验证方式

用 Go 的 `-overlay` 分别移除关键检查，依次运行原测试和补强的测试，确认失败来自预期的契约错误。恢复原实现后做竞态和乱序回归，按仓库流程审查并执行提交检查。

## 二、实际改动

### 2.1 变更文件

在 [contracts_test.go](../pkg/ruleengine/contracts_test.go) 增加 `TestCompileFieldContracts`。同一个手动触发的图将映射结果通过别名传给设备属性设置动作。八个场景共用图结构和诊断断言，先核对正常输出，再分别改变来源字段或目标字段。枚举用例的两个范围都包含字面量 0，能单独检验成员集合差异。成员顺序不同但集合相同的对照应当通过。

### 2.2 与计划的偏差

初稿只检查格式 2。临时让格式 1 略过字段匹配后，初稿仍然通过。补入 `Compile` 和 `CompileAdvanced` 两个入口的类型、单位检查，成员集合检查按 [R0](0309-rule-enhancements.md) 只针对格式 2。

### 2.3 验证结果

在基线 `517227f3` 上，Go 1.27.5、`GOMAXPROCS=2`，用 `go test -trimpath -shuffle=482737 -count=1 -overlay=<清单> ./pkg/ruleengine` 对照原包测试和补强后的包测试。每次仅替换一个生产文件的临时副本，不同时启用覆盖率。六个变异在原包测试下均退出 0，补强后均退出 1，失败只来自下表所列子测试。

| 临时变异 | 检出的子测试 |
|---|---|
| `matchesField` 忽略类型 | `outputType`、`inputType` |
| `matchesField` 忽略单位 | `outputUnit`、`inputUnit` |
| `matchesField` 忽略枚举成员 | `outputMembers`、`inputMembers` |
| `validateNodes` 仅读取已存在的输出，不核对字段 | `outputType`、`outputUnit`、`outputMembers` |
| `assignments` 仅检查目标键存在 | `inputType`、`inputUnit`、`inputMembers` |
| `matchesField` 对第一版直接返回真 | `outputType`、`outputUnit`、`inputType`、`inputUnit` |

输出错误应在 `reads.setting` 报 `UNKNOWN_OUTPUT`，输入错误应在节点 `set` 的 `inputs.value` 报 `INCOMPATIBLE_RESULT`。六种变异均错误地产生了空诊断。另将相同摄氏单位的字段判定为不匹配，原 `TestWindowPrefixAndCompatibility` 和新增 `match` 均失败，确认替换生效。

无变异时，原包和补强后的包均按上述固定种子通过。单独使用 `-race -trimpath -shuffle=on -count=1 -covermode=atomic` 复核五个契约相关测试全部通过，类型或单位不一致时的拒绝分支命中 8 次。

独立初审通过，核对了两个编译入口和声明确实解析到现有输出、动作输入的前提。

在纳入开发入口后执行 `make test-focus BASE=HEAD`，实际重跑 pkg/ruleengine，耗时 17.542 秒，通过。仓库所有者指定本批只在最后一轮执行全仓测试。本主题提交前做定向复验，全仓集成与完整 CI 在合入主干前统一验证，结果归入 0336。

首轮 `make test-integration` 在第 18 个模块 services/product 失败。`TestScriptTopicBinding` 准备数据时，`newScriptFlow` 的 CreateProduct 收到 `DeadlineExceeded`。该客户端的单次超时为 5 秒，不重试。失败时有多个重型任务并发，主机出现较高的内存和 I/O 压力。保持原配置，在同一基线单独执行 `make test-integration MODULES=services/product`，158.99 秒通过。不能据此断定首轮超时的原因。

### 2.4 遗留问题与后续事项

这六项来自字段匹配的定向试验，不能外推其他包或推算所有规则错误的检出率。测试传入明确的目标字段表。格式 1 的设备动作还由目录层校验类型和单位，本次未验证从目录查询到设备执行的完整链路。
