# Runbook：IotIamInternalLatencyBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamInternalLatencyBudgetBurn`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致；快速燃烧与慢速燃烧两条规则同名） |
| 所属服务 | `services/iam`（部署单元：iam，`InternalService`） |
| 严重级别 | critical（1h / 5m 或 6h / 30m 窗口）、warning（1d / 2h 或 3d / 6h 窗口） |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）RED 面板 |
| 关联 SLO | 内部 RPC 延迟：30 天内耗时 ≤ 50ms 的 `InternalService` 调用占比 ≥ 99%（Sloth 规格 `deploy/observability/slo/iam.yaml`） |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

SLI 为 gRPC 耗时直方图中 `le="0.05"` 桶的占比，四个内部方法合并计算；错误预算 1%。窗口与燃烧率阈值取 Sloth 默认（google-30d）：critical 为 14.4 倍（1h / 5m）或 6 倍（6h / 30m），warning 为 3 倍（1d / 2h）或 1 倍（3d / 6h）。规则手写（遗留 N-6）。

告警引用记录规则 `service:iam_internal_slow:ratio_rate{5m,30m,1h,2h,6h,1d,3d}`（同一规则文件，OBS-90），各窗口只有区间不同，以 1h 为例：

```yaml
- record: service:iam_internal_slow:ratio_rate1h
  expr: |
    1 - sum(rate(grpc_server_handling_seconds_bucket{grpc_service="iot.iam.v1.InternalService", le="0.05"}[1h]))
      / sum(rate(grpc_server_handling_seconds_count{grpc_service="iot.iam.v1.InternalService"}[1h]))
  labels:
    service: iam

- alert: IotIamInternalLatencyBudgetBurn
  expr: |
    (
      service:iam_internal_slow:ratio_rate1h > (14.4 * 0.01)
        and service:iam_internal_slow:ratio_rate5m > (14.4 * 0.01)
    )
    or
    (
      service:iam_internal_slow:ratio_rate6h > (6 * 0.01)
        and service:iam_internal_slow:ratio_rate30m > (6 * 0.01)
    )
  labels:
    severity: critical
    service: iam
  annotations:
    summary: "iam 内部 RPC 延迟错误预算快速消耗"
    description: "InternalService 耗时超过 50ms 的比例为 {{ $value | humanizePercentage }}：1h/5m 超过 99% 目标的 14.4 倍或 6h/30m 超过 6 倍预算消耗速率"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-internal-latency-budget-burn.md"
- alert: IotIamInternalLatencyBudgetBurn
  expr: |
    (
      service:iam_internal_slow:ratio_rate1d > (3 * 0.01)
        and service:iam_internal_slow:ratio_rate2h > (3 * 0.01)
    )
    or
    (
      service:iam_internal_slow:ratio_rate3d > (1 * 0.01)
        and service:iam_internal_slow:ratio_rate6h > (1 * 0.01)
    )
  labels:
    severity: warning
    service: iam
  annotations:
    summary: "iam 内部 RPC 延迟错误预算持续消耗"
    description: "InternalService 耗时超过 50ms 的比例为 {{ $value | humanizePercentage }}：1d/2h 超过 99% 目标的 3 倍或 3d/6h 超过 1 倍预算消耗速率"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-internal-latency-budget-burn.md"
```

## 2. 含义

- 内部 RPC 是 apigw 与各业务服务的鉴权依赖，调用方超时 1 秒；持续变慢会拖慢全平台请求，并在缓存过期集中重取时放大。
- 常见原因：
  - `ResolveRolePermissions` / `ExpandDepartments`：大租户的角色或部门树数据量大，数据范围合成接近上限（`iot_iam_data_scope_truncated_total` 增长）；缺少索引或统计信息过期。
  - `ResolveAccessKey`：KMS 解密慢（DEK 未缓存时访问 KMS，超时 5 秒）。
  - PostgreSQL 连接池等待、锁等待（例如批量变更角色或部门时）。
  - 缓存集中失效（权限广播后各服务同时重取）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 鉴权变慢，用户请求整体延迟上升；接近 1 秒时调用方超时并重试，放大负载 | 各方法 P99 |
| 设备 | 间接 | — |
| 数据 | 无 | — |
| 外部系统 | AK/SK 调用变慢 | `ResolveAccessKey` P99 |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟 | 值班电话 / IM，同时通知服务负责人 |
| warning | 30 分钟 | 4 小时 | 值班 IM |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["按方法拆分 P99 与调用量"]
  B --> C{"调用量是否突增"}
  C -->|是| D["定位调用方<br/>缓存失效或重试风暴"]
  C -->|否| E{"哪个方法变慢"}
  E -->|ResolveAccessKey| F["检查 KMS 延迟"]
  E -->|"角色 / 部门类"| G["检查数据库与数据量"]
```

1. **按方法拆分**：

   ```promql
   histogram_quantile(0.99, sum by (le, grpc_method) (rate(grpc_server_handling_seconds_bucket{grpc_service="iot.iam.v1.InternalService"}[5m])))
   sum by (grpc_method) (rate(grpc_server_handled_total{grpc_service="iot.iam.v1.InternalService"}[5m]))
   sum by (caller, method) (rate(iot_iam_internal_calls_total[5m]))
   sum(rate(iot_iam_data_scope_truncated_total[5m]))
   sum by (reason, version) (rate(iot_iam_perm_version_bumps_total[5m]))
   iot_db_pool_acquired_conns{service="iam"} / iot_db_pool_max_conns{service="iam"}
   ```

   权限版本递增后调用量突增，通常是各服务的 authz 缓存集中失效后重取。
2. **慢 trace**：

   ```traceql
   { resource.service.name = "iam" && name =~ "iam.(ResolveAccessKey|ResolveRolePermissions|ExpandDepartments|ListTenantStates)" && duration > 50ms }
   ```

3. **数据库**：本地以 `iam_ro` 账号查看 `pg_stat_statements` 中耗时最高的语句与 `pg_stat_activity` 中的等待。

## 6. 处置

### 6.1 缓解

- 调用量突增：确认调用方缓存与重试配置；扩容 iam 副本与数据库连接池（确认 PostgreSQL 余量）。
- 数据库：处理锁等待与长事务；必要时 `ANALYZE` 相关表。
- KMS 慢：恢复 KMS 性能；DEK 缓存 5 分钟，缓存命中后不再访问 KMS。

### 6.2 修复

- 慢查询：补索引或优化语句（新建改动记录，迁移只前滚）。
- 大租户的数据范围合成：评估数据量与上限，记录到容量改进项。

### 6.3 回滚

- 发布引起的退化：回滚应用版本，不执行 down 迁移。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | critical 5 分钟内确认，warning 30 分钟内确认 |
| 2 | iam 服务负责人 | critical 15 分钟内未缓解 | 接到通知后 15 分钟内响应 |
| 3 | 架构组 / DBA | 需要调整数据库或容量 | 接到通知后 30 分钟内响应 |

## 8. 事后

- 记录本次消耗的错误预算；critical 事件在 5 个工作日内完成复盘。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §8.4（数据范围）、§9.2（内部 API）、§12、§15
- SLO 规格：`deploy/observability/slo/iam.yaml`；告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
- [可观测性规范](../../../standards/observability.md) §6.2
