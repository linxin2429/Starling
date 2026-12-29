---
paths:
  - "deploy/observability/**"
  - "docs/ops/runbooks/**"
---

# 可观测性

- 改规则、看板或处置手册后运行 `scripts/verify-observability-rules.sh --grafana`，`make ci` 和 GitHub 都不执行它。
- 只有 alarm、data、notify、rule、scheduler 的 SLO 由 `deploy/observability/slo/generate.sh` 生成规则。其他服务改了 SLO 后，还要手工修改对应的规则文件。
- 告警依赖 `increase()` 时，计数器在启动时预先输出 0，否则第一次事件不会触发告警。
- 新增消费者或运行单元时，更新 `deploy/observability/prometheus/rules/mq.rules.yaml` 和 `deploy/observability/prometheus/rules/infra.rules.yaml` 中写死的名单，否则它消失时没有告警。
- 每条告警都有处置手册。手册引用了规则原文，修改规则时一并更新，脚本只核对名称和路径。
