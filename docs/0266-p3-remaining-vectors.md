# 0266 补齐 P3 验收向量与解析入口 fuzz

| 项目 | 内容 |
|---|---|
| 编号 | 0266 |
| 日期 | 2026-12-28 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [阶段验收 §5.1、§6.2～6.4](design/p3-acceptance.md)、[持续判定参考序列](design/rule-runtime.md)、[0258](0258-p3-acceptance.md) |

## 一、计划

### 1.1 背景与目标

对照阶段验收设计复核时，发现三组写明输入和预期的向量没有原样用例，部分解析入口也没有连续 5 分钟的 fuzz 记录。补齐后，非压测条目都有可重复执行的证据。

### 1.2 范围

- 做：80/78 ℃ 参考序列。属性、事件、上下线、RAW、指令、手动和 Webhook 入口使用同一动作的重复投递矩阵。指令终态乱序到达且期间切版的选版用例。逐目标执行缺少记录的 fuzz。
- 不做：压测、真实外部投递、生产代码调整。发现缺陷时另行登记。

### 1.3 方案要点

- 参考序列放在规则核心包，每步经过状态序列化与恢复，等同于逐步重启。
- 入口矩阵和切版用例使用真实 PostgreSQL，直接核对执行数和动作数。告警、cron 和周期聚合入口的重复投递沿用已有集成用例。
- fuzz 每个目标单独连续运行 5 分钟，不缩短时长。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 仅 rule 与 `pkg/ruleengine` 的测试 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

只增加测试，回滚本提交即可。

### 1.6 验证方式

新用例带竞态检测重复执行，规则工作流集成测试、静态检查和 `make ci` 通过，逐目标保存 fuzz 结论。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/ruleengine/reference_test.go` | 原样复现 80/78 ℃ 参考序列，另测 10:11 同刻回到 79 ℃ 时取消恢复 |
| 新增 | `services/rule/internal/data/workflow/entry_matrix_integration_test.go` | 七种入口的重复投递矩阵，指令终态乱序且期间切版的选版 |
| 修改 | `docs/ops/p3-acceptance.md` | 组件级结果补充参考序列、入口矩阵和 fuzz |
| 删除 | 无 | |

### 2.2 与计划的偏差

未发现产品缺陷，没有修改生产代码。

### 2.3 验证结果

- `go test -race -run TestReferenceHoldSequence ./ruleengine` 通过。原序列仅在 10:08、10:11 各输出一次，旧代到期重投两次均忽略。
- `go test -race -tags integration -count=3 -shuffle=on -run '^(TestEntryMatrix|TestCommandCutover)$' ./internal/data/workflow` 通过。每种入口投三次只有一个执行和一个动作。属性、事件、上下线、RAW 和指令入口另核对模拟与补传输入，动作数为零。Webhook 缺少应用身份时拒绝。
- 指令用例中补记修订 8 先到不触发，原事件 7 投两次只触发旧版一次，新版为零。缺终态修订、完成时间或写出证据的五种输入均不触发。
- 以 `go test -run '^$' -parallel=1 -fuzz '^目标$' -fuzztime=5m` 逐个运行 22 个目标，全部通过：
  - `pkg`：FuzzProof、FuzzBusinessKey、FuzzCheckpoint、FuzzExpression。
  - alarm：FuzzTuple、FuzzCSV。
  - data：FuzzStateCover、FuzzExportCells、FuzzRuleAggregateMerge、FuzzReplayProof、FuzzPrivateStage、FuzzExportSelector。
  - processor：FuzzProcessingPlan。
  - rule：FuzzDefinition、FuzzParameters、FuzzParseFields、FuzzDecodeFrame、FuzzSubscriptionEvent，以及 `biz/subscription` 的 FuzzProjection。
  - test：FuzzTerminalRows、FuzzReadWorksheet、FuzzSubscriptionFrame。
- rule 工作流集成测试、相关包静态检查和 `make ci BASE=main` 通过。

### 2.4 遗留问题与后续事项

以下场景由分项用例分别覆盖，尚无单个贯穿用例，后续按需补充：

- 同一批样本同时含继承、覆盖、定版子场景、延迟和三类副作用的试跑对比。
- 通知在发生后 30 分钟才实际发送，再按发送时刻计算 71 小时末次查证。
- 订阅组同时存在未确认租约、高位确认和延迟否认时改 ACL，再重定位。
- 来源设备同批移出并重新加入时，旧成员段对通知、转发、订阅和离线命令同时失效。

压测仍未执行。
