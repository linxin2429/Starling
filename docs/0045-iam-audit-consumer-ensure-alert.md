# 0045 iam：审计消费者 durable 确保失败告警

| 项目 | 内容 |
|---|---|
| 编号 | 0045 |
| 日期 | 2026-12-06 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [0038](0038-pkg-apigw-prereq.md) §1.5、§2.4；[0044](0044-apigw-deploy-observability-e2e.md) §2.4；[iam 设计](design/iam.md) §15 |

## 一、计划

### 1.1 背景与目标

0038（apigw 前置 P-B）把 `pkg/mq` 消费者的 durable 确保失败从「`Run` 返回错误、进程退出」改为按 1s～30s 退避重试，并新增 `iot_mq_consumer_ensure_errors_total{consumer}`。apigw 的两个消费者由 `IotApigwDomainConsumerStuck` 覆盖，但 iam 的 `iam-audit` 没有对应告警：确保成功前消费者不输出积压指标，`IotIamAuditConsumerLagHigh` 无法触发，进程也不退出，审计落库停止只能从 WARN 日志发现。0038 §2.4 要求在 apigw 上线、该 pkg 行为进入生产之前补齐。

目标：新增告警 `IotIamAuditConsumerEnsureFailing`、对应 runbook 与 promtool 规则测试。

### 1.2 范围

- 做：`iam.rules.yaml` 新增告警；`tests/iam.rules.test.yaml` 新增测试组；新增 runbook 并登记索引；iam 设计 §15 告警表加一行。
- 不做：其他服务的消费者告警（各服务接入时按同一写法补充）；`pkg/mq` 行为不变。

### 1.3 方案要点

- 表达式：`sum by (consumer) (increase(iot_mq_consumer_ensure_errors_total{consumer="iam-audit"}[2m])) > 0`，`for: 5m`，severity critical。
- 持续失败时退避上限为 30 秒，每 30 秒内至少计数一次，2 分钟窗口恒大于 0；失败停止后 2 分钟内条件转为假。`for: 5m` 排除只持续一两分钟的瞬时失败（如 NATS 重启）。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无代码改动 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | Prometheus 规则新增 1 条告警 |

### 1.5 风险与回滚

- 误报：瞬时失败超过约 3 分钟才会触发，此时 NATS 本身的告警通常已触发，两者同时出现时按 NATS 处置。回滚：删除该规则即可。

### 1.6 验证方式

- promtool `check rules`、`test rules`；反向验证：把 `for` 改为 2m 时测试必须失败。
- `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/ops/runbooks/iam/iot-iam-audit-consumer-ensure-failing.md` | 告警 runbook：授权缺失、durable 配置冲突、JetStream 不可用三类原因的排查与处置 |
| 新增 | `docs/0045-iam-audit-consumer-ensure-alert.md` | 本记录 |
| 修改 | `deploy/observability/prometheus/rules/iam.rules.yaml` | 「审计落库」部分新增 `IotIamAuditConsumerEnsureFailing` |
| 修改 | `deploy/observability/prometheus/rules/tests/iam.rules.test.yaml` | 新增测试组：瞬时失败（约 45 秒）不触发、持续失败约 5 分钟后触发、恢复后解除 |
| 修改 | `docs/ops/runbooks/iam/README.md` | 告警索引加一行 |
| 修改 | `docs/design/iam.md` | §15 告警表加一行 |

### 2.2 与计划的偏差

- 0038 §2.4 原定的表达式为 `increase(...[5m]) > 0`、`for: 2m`。按这个写法，任何一次已自愈的瞬时失败都会让 5 分钟窗口持续为真并触发 critical，因此改为 2 分钟窗口加 `for: 5m`，只对持续失败告警。

### 2.3 验证结果

| 命令 / 检查 | 结果 |
|---|---|
| promtool（`prom/prometheus:v3.16.0`）`check rules iam.rules.yaml` | 通过，52 条规则 |
| promtool `test rules tests/iam.rules.test.yaml` | 通过 |
| 反向验证：临时副本把该告警的 `for` 改为 2m | 测试失败（7m15s 处瞬时失败被判为 firing），说明测试能发现时长回退 |
| `make ci` | 通过 |

### 2.4 遗留问题与后续事项

- 无。
