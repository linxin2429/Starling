# Runbook：IotIamInternalAvailabilityBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamInternalAvailabilityBudgetBurn`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致；快速燃烧与慢速燃烧两条规则同名） |
| 所属服务 | `services/iam`（部署单元：iam，`InternalService`） |
| 严重级别 | critical（1h / 5m 或 6h / 30m 窗口）、warning（1d / 2h 或 3d / 6h 窗口） |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）RED、AK 解析与内部调用面板 |
| 关联 SLO | 内部 RPC 可用性：30 天内非服务端错误的 `InternalService` 调用占比 ≥ 99.95%（Sloth 规格 `deploy/observability/slo/iam.yaml`） |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

`InternalService` 的四个方法（`ResolveRolePermissions`、`ExpandDepartments`、`ResolveAccessKey`、`ListTenantStates`）合并计算；错误码为 `Unknown|Internal|Unavailable|DataLoss|DeadlineExceeded`，`PermissionDenied`、`NotFound` 等不计为错误。错误预算 0.05%。窗口与燃烧率阈值取 Sloth 默认（google-30d）：critical 为 14.4 倍（1h / 5m）或 6 倍（6h / 30m），warning 为 3 倍（1d / 2h）或 1 倍（3d / 6h）。规则手写（遗留 N-6）。

告警引用记录规则 `service:iam_internal_errors:ratio_rate{5m,30m,1h,2h,6h,1d,3d}`（同一规则文件，OBS-90），各窗口只有区间不同，以 1h 为例：

```yaml
- record: service:iam_internal_errors:ratio_rate1h
  expr: |
    sum(rate(grpc_server_handled_total{grpc_service="iot.iam.v1.InternalService", grpc_code=~"Unknown|Internal|Unavailable|DataLoss|DeadlineExceeded"}[1h]))
      / sum(rate(grpc_server_handled_total{grpc_service="iot.iam.v1.InternalService"}[1h]))
  labels:
    service: iam

- alert: IotIamInternalAvailabilityBudgetBurn
  expr: |
    (
      service:iam_internal_errors:ratio_rate1h > (14.4 * 0.0005)
        and service:iam_internal_errors:ratio_rate5m > (14.4 * 0.0005)
    )
    or
    (
      service:iam_internal_errors:ratio_rate6h > (6 * 0.0005)
        and service:iam_internal_errors:ratio_rate30m > (6 * 0.0005)
    )
  labels:
    severity: critical
    service: iam
  annotations:
    summary: "iam 内部 RPC 可用性错误预算快速消耗"
    description: "InternalService 服务端错误比例为 {{ $value | humanizePercentage }}：1h/5m 超过 99.95% 目标的 14.4 倍或 6h/30m 超过 6 倍预算消耗速率"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-internal-availability-budget-burn.md"
- alert: IotIamInternalAvailabilityBudgetBurn
  expr: |
    (
      service:iam_internal_errors:ratio_rate1d > (3 * 0.0005)
        and service:iam_internal_errors:ratio_rate2h > (3 * 0.0005)
    )
    or
    (
      service:iam_internal_errors:ratio_rate3d > (1 * 0.0005)
        and service:iam_internal_errors:ratio_rate6h > (1 * 0.0005)
    )
  labels:
    severity: warning
    service: iam
  annotations:
    summary: "iam 内部 RPC 可用性错误预算持续消耗"
    description: "InternalService 服务端错误比例为 {{ $value | humanizePercentage }}：1d/2h 超过 99.95% 目标的 3 倍或 3d/6h 超过 1 倍预算消耗速率"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-internal-availability-budget-burn.md"
```

## 2. 含义

- 内部 RPC 是 apigw 与各业务服务做鉴权的依赖：调用方超时 1 秒，只对 `UNAVAILABLE` 重试（grpcx 默认 3 次）；各服务的 authz 缓存（5 分钟）与 apigw 的 AK 缓存（60 秒）可以吸收短时故障（设计 §13）。
- 常见原因：PostgreSQL 不可用或连接池耗尽；KMS 不可用（只影响 `ResolveAccessKey`，见下）；发布缺陷。

**KMS 不可用对 AK 解析的影响**（`ResolveAccessKey` 先在只读快照中判定 AK，再在快照外解密 SK）：

| AK 状态 | KMS 不可用、DEK 未缓存时的返回 |
|---|---|
| 有效（存在、未过期、应用启用、负责人有效） | 解密失败，原样返回 `UNAVAILABLE`（计入本 SLI） |
| 不存在、已过期、应用禁用等 | `ACCESS_KEY_NOT_FOUND`（与 KMS 无关） |

- 已解密的 DEK 缓存 5 分钟，apigw 的 AK 缓存 60 秒，短时 KMS 故障对已缓存的 AK 无影响。
- 风险：apigw 若把这两种结果分别映射为 5xx 与 401，外部可以在 KMS 故障期间借响应差异判断某个 AK 是否有效。iam 不伪装错误（fail-fast）；apigw 对外如何统一响应由 apigw 设计决定。KMS 故障持续时，把它视为安全相关事件：缩短故障时间，并在恢复后检查故障期间 AK 签名请求的来源分布，留意是否有针对大量 AK 的探测。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 缓存过期后：各服务无法解析角色权限与部门展开，用户请求鉴权失败；AK/SK 调用失败；租户状态同步延迟 | `sum by (grpc_method, grpc_code) (...)` |
| 设备 | 间接：依赖鉴权的设备管理接口失败 | — |
| 数据 | 无 | — |
| 外部系统 | 开放平台（AK/SK）调用方失败 | `ResolveAccessKey` 错误率 |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟 | 值班电话 / IM，同时通知服务负责人 |
| warning | 30 分钟 | 4 小时 | 值班 IM |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["按方法与错误码拆分"]
  B --> C{"只有 ResolveAccessKey 失败"}
  C -->|是| D{"日志是否为解密 SK 失败"}
  D -->|是| E["KMS 故障<br/>恢复 KMS 并评估探测风险"]
  D -->|否| F["检查数据库"]
  C -->|否| G{"PostgreSQL 是否正常"}
  G -->|否| H["恢复数据库或连接池"]
  G -->|是| I["检查最近发布并按 trace 定位"]
```

1. **拆分错误**：

   ```promql
   sum by (grpc_method, grpc_code) (rate(grpc_server_handled_total{grpc_service="iot.iam.v1.InternalService", grpc_code!="OK"}[5m]))
   sum by (result) (rate(iot_iam_access_key_resolves_total[5m]))
   sum by (caller, method, result) (rate(iot_iam_internal_calls_total[5m]))
   sum by (result) (rate(iot_db_tx_total{service="iam"}[5m]))
   ```

2. **日志与追踪**：

   ```logql
   {service_name="iam"} | method=~"/iot.iam.v1.InternalService/.*" | level="ERROR"
   {service_name="iam"} |= "解密访问密钥 SK"
   ```

   ```traceql
   { resource.service.name = "iam" && name =~ "iam.(ResolveAccessKey|ResolveRolePermissions|ExpandDepartments|ListTenantStates)" && status = error }
   ```

3. **KMS**：本地 KMS 为 `local` 密钥环（随进程加载，不会不可用）；Transit 环境检查 OpenBao / Vault 的可用性与 iam 的 token 是否有效。

## 6. 处置

### 6.1 缓解

- PostgreSQL 故障：按数据库 runbook 恢复；调用方缓存吸收短时故障。
- KMS 故障：恢复 KMS；期间有效 AK 的请求失败。不要通过缓存 `UNAVAILABLE` 结果或伪装为 `ACCESS_KEY_NOT_FOUND` 来缓解。
- 发布缺陷：回滚。
- 容量：扩容 iam 副本。

### 6.2 修复

- 按根因修复；KMS 故障后复核故障期间的 AK 请求来源。

### 6.3 回滚

- 回滚应用版本，不执行 down 迁移。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | critical 5 分钟内确认，warning 30 分钟内确认 |
| 2 | iam 服务负责人 | critical 15 分钟内未缓解 | 接到通知后 15 分钟内响应 |
| 3 | 架构组 | critical 30 分钟内未缓解，或多服务鉴权失败 | 接到通知后 30 分钟内响应 |
| 4 | 安全值班 | KMS 故障持续，或发现 AK 探测迹象 | 立即通知 |

## 8. 事后

- 记录本次消耗的错误预算；critical 事件在 5 个工作日内完成复盘。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §6.4（AK/SK）、§9.2（内部 API）、§13、§15
- 关联运维：[SK 泄露处置](access-key-leak.md)
- SLO 规格：`deploy/observability/slo/iam.yaml`；告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
- [可观测性规范](../../../standards/observability.md) §6.2
