# Runbook：{AlertName}

<!--
使用说明（填写完成后删除本注释及所有提示注释）：
1. 每条告警规则都必须有 runbook，复制本模板到 docs/ops/runbooks/<svc>/<告警名 kebab-case>.md（如 docs/ops/runbooks/processor/iot-processor-consumer-lag-high.md）。
2. 告警规则的 annotations.runbook_url 指向本文件；本文件「告警定义」与规则文件保持一致。
3. 排查步骤要可直接执行：给出看板名称、可复制的查询和命令，不写「检查一下系统」这类空话。
4. 每次真实处置或演练后更新「最后验证」日期和步骤。
5. 图只用 Mermaid；查询与命令用代码块并标注语言。
-->

| 项目 | 内容 |
|---|---|
| 告警名称 | `{AlertName}`（与 PrometheusRule 的 `alert` 字段一致） |
| 所属服务 | `services/{svc}`（部署单元：{例如 writer}） |
| 严重级别 | critical / warning / info（级别定义见 observability.md） |
| 负责人 | {服务负责人 / 团队} |
| 值班组 | {值班组名称} |
| 看板 | {Grafana 看板名称与 UID} |
| 关联 SLO | {SLO 名称；非燃烧率告警写「无」} |
| 最后验证 | YYYY-MM-DD（演练或真实处置后更新） |

## 1. 告警定义

<!-- 粘贴规则原文；修改规则时同步更新本节。下例中的指标为示例，替换为本服务实际指标。 -->

```yaml
- alert: IotExampleErrorRateHigh
  expr: |
    sum(rate(grpc_server_handled_total{grpc_service="iot.example.v1.ExampleService", grpc_code=~"Internal|Unknown|DataLoss|Unavailable|DeadlineExceeded"}[5m]))
      /
    sum(rate(grpc_server_handled_total{grpc_service="iot.example.v1.ExampleService"}[5m])) > 0.05
  for: 10m
  labels:
    severity: critical
    service: example
  annotations:
    summary: "example 服务错误率超过 5%"
    description: "最近 10 分钟错误率为 {{ $value | humanizePercentage }}"
    runbook_url: "{文档站地址}/docs/ops/runbooks/example/iot-example-error-rate-high.md"
```

## 2. 含义

<!-- 用一两句话说明告警触发时系统处于什么状态，以及阈值是如何确定的。 -->

- 触发条件：{例如：5 分钟窗口内错误请求占比持续 10 分钟超过 5%}
- 阈值依据：{例如：SLO 99.9% 对应的快速燃烧率 / 压测基线}
- 常见原因：{例如：依赖 PostgreSQL 超时、发布引入缺陷、某租户异常流量}

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | {单租户 / 部分租户 / 全平台} | {按租户统计的业务指标或日志中的 tenant_id 分布} |
| 设备 | {上行延迟、掉线、指令失败等} | {连接数、消息速率、指令 RTT} |
| 数据 | {是否丢失、延迟写入、重复（幂等覆盖可消除）} | {JetStream 积压、DLQ 增量、写入失败计数} |
| 外部系统 | {sink 转发、通知送达是否受影响} | {sink 失败率、熔断状态} |

## 4. 严重级别与响应时限

<!-- 默认值如下，服务可按 SLO 收紧；修改需在改动记录中说明。 -->

| 级别 | 判定 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|---|
| critical | 核心链路中断、SLO 快速燃烧、可能丢数据 | 5 分钟 | 30 分钟 | 值班电话 / IM，同时通知服务负责人 |
| warning | 部分功能受损、SLO 慢速燃烧、积压上升 | 30 分钟 | 4 小时 | 值班 IM |
| info | 趋势性风险（容量、证书将到期等） | 下一个工作日 | 按计划处理 | 工单 |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"是否同时有依赖组件告警"}
  B -->|是| C["优先处理依赖组件<br/>PostgreSQL / NATS / Valkey / TDengine"]
  B -->|否| D{"近 1 小时是否有发布或配置变更"}
  D -->|是| E["评估回滚或关闭开关"]
  D -->|否| F["指标定位<br/>RED / 积压 / 资源"]
  F --> G["追踪定位<br/>错误与慢请求的 span"]
  G --> H["日志定位<br/>按 trace_id 关联"]
  C --> I["执行处置并观察恢复"]
  E --> I
  H --> I
  I --> J{"是否在缓解目标内恢复"}
  J -->|否| K["按升级路径升级"]
  J -->|是| L["持续观察后关闭并复盘"]
```

1. **确认范围**：打开看板 {看板名称}，确认告警是否真实、影响哪些实例 / 部署单元；在 Alertmanager 中查看同一时间段的其他告警，依赖组件告警优先处理。
2. **查看最近变更**：发布记录（`helm history`）、配置变更、最近的改动记录（`make changes`）。
3. **指标定位**：

   ```promql
   # 按方法与状态码查看错误速率（gRPC 标准指标，见 observability.md）
   sum by (grpc_method, grpc_code) (rate(grpc_server_handled_total{grpc_service="iot.example.v1.ExampleService", grpc_code!="OK"}[5m]))

   # P99 延迟
   histogram_quantile(0.99, sum by (le, grpc_method) (rate(grpc_server_handling_seconds_bucket{grpc_service="iot.example.v1.ExampleService"}[5m])))

   # 消费积压
   max by (stream, consumer) (iot_mq_consumer_pending_messages)

   # 实例重启次数
   increase(kube_pod_container_status_restarts_total{namespace="{ns}", container="{svc}"}[30m])
   ```

4. **追踪定位**（Tempo，经指标 exemplar 跳转或直接查询）：

   ```traceql
   { resource.service.name = "{svc}" && status = error }
   { resource.service.name = "{svc}" && duration > 1s }
   ```

5. **日志定位**（Loki；标签名以实际采集配置为准，见 observability.md）：

   ```logql
   {service_name="{svc}"} | json | level="ERROR"
   sum by (error_reason) (count_over_time({service_name="{svc}"} | json | level="ERROR" [15m]))
   {service_name="{svc}"} | json | trace_id="{trace_id}"
   sum(count_over_time({service_name="{svc}"} | json | level="ERROR" [5m]))
   ```

6. **检查实例与依赖**：

   ```bash
   # 实例状态与事件
   kubectl -n {ns} get pods -l app.kubernetes.io/name={svc} -o wide
   kubectl -n {ns} describe pod {pod}

   # 就绪检查（管理端口）
   kubectl -n {ns} port-forward pod/{pod} {admin-port}:{admin-port}
   curl -s http://127.0.0.1:{admin-port}/readyz

   # 发布历史
   helm -n {ns} history {release}

   # NATS 消费者积压与重投
   nats consumer info {stream} {consumer}
   ```

7. **记录现象**：把关键时间点、查询结果和判断写入值班记录，供复盘使用。

## 6. 处置

### 6.1 缓解

<!-- 先止血，再查根因。按优先级列出本告警适用的手段，写清命令和风险。 -->

- 回滚最近一次发布或关闭相关功能开关（见 6.3）。
- 扩容：提高副本数或 HPA / KEDA 上限，确认依赖（数据库连接数、NATS MaxAckPending）能承受。
- 限流与隔离：对异常租户限流，sink 按租户 × 目标熔断，暂停异常规则。
- 依赖故障：等待依赖恢复期间，上行消息在 JetStream 中缓冲（EVENTS 保留 24h），不要手动删除流数据。

### 6.2 修复

- 定位根因后按正常流程修复：新建改动记录 → 编码 → `make ci` → 补写记录 → 提交。
- 临时手工操作（如手动重放 DLQ、修正数据）必须记录命令、执行人和时间。

### 6.3 回滚

```bash
helm -n {ns} rollback {release} {revision}
```

- 数据库迁移只前滚，不执行 down 迁移；依赖 expand / contract 保证旧版本可在新 schema 上运行。
- 数据修复使用可重入任务；DLQ 消息经 data-api 查看后重放或丢弃。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | critical 5 分钟内确认，warning 30 分钟内确认 |
| 2 | 服务负责人 | critical 15 分钟内未缓解，或需要业务判断 | 接到通知后 15 分钟内响应 |
| 3 | 架构组 | critical 30 分钟内未缓解，或涉及跨服务、数据丢失风险 | 接到通知后 30 分钟内响应 |
| 4 | 仓库所有者 | 多数租户受影响超过 1 小时，或疑似安全事件 | 立即通知；安全事件同时按安全策略处理 |

| 角色 | 联系方式 |
|---|---|
| 值班组 | {IM 群 / 电话} |
| 服务负责人 | {姓名 / 联系方式} |
| 架构组 | {联系方式} |

## 8. 事后

- 关闭告警前确认指标恢复，并持续观察 {30} 分钟。
- critical 事件在 5 个工作日内完成无责复盘：时间线、根因、影响面、改进项。
- 改进项落为改动记录（`docs/NNNN-*.md`）；涉及架构或技术选型调整的写 ADR。
- 更新本 runbook：补充新的排查步骤、查询和阈值，刷新「最后验证」日期。
- 误报或噪声告警：调整规则（阈值、`for`、抑制关系），并在改动记录中说明。

## 9. 相关链接

- 服务设计文档：`docs/design/{svc}.md`
- 看板：{Grafana 看板地址}
- 告警规则文件：{规则文件路径}
- [可观测性规范](../standards/observability.md)、[日志规范](../standards/logging.md)
- [安全策略](../../SECURITY.md)（疑似安全事件时）
