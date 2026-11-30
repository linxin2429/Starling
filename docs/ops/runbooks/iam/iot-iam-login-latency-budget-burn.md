# Runbook：IotIamLoginLatencyBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamLoginLatencyBudgetBurn`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致；快速燃烧与慢速燃烧两条规则同名） |
| 所属服务 | `services/iam`（部署单元：iam，`AuthService.Login`） |
| 严重级别 | critical（1h / 5m 或 6h / 30m 窗口）、warning（1d / 2h 或 3d / 6h 窗口） |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）登录结果与耗时面板 |
| 关联 SLO | 登录延迟：30 天内耗时 ≤ 500ms 的 `Login` 占比 ≥ 99%（Sloth 规格 `deploy/observability/slo/iam.yaml`） |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

SLI 为 gRPC 耗时直方图中 `le="0.5"` 桶的占比，错误预算为 1%。窗口与燃烧率阈值取 Sloth 默认（google-30d）：critical 为 14.4 倍（1h / 5m）或 6 倍（6h / 30m），warning 为 3 倍（1d / 2h）或 1 倍（3d / 6h）。规则手写（遗留 N-6）。

告警引用记录规则 `service:iam_login_slow:ratio_rate{5m,30m,1h,2h,6h,1d,3d}`（同一规则文件，OBS-90），各窗口只有区间不同，以 1h 为例：

```yaml
- record: service:iam_login_slow:ratio_rate1h
  expr: |
    1 - sum(rate(grpc_server_handling_seconds_bucket{grpc_service="iot.iam.v1.AuthService", grpc_method="Login", le="0.5"}[1h]))
      / sum(rate(grpc_server_handling_seconds_count{grpc_service="iot.iam.v1.AuthService", grpc_method="Login"}[1h]))
  labels:
    service: iam

- alert: IotIamLoginLatencyBudgetBurn
  expr: |
    (
      service:iam_login_slow:ratio_rate1h > (14.4 * 0.01)
        and service:iam_login_slow:ratio_rate5m > (14.4 * 0.01)
    )
    or
    (
      service:iam_login_slow:ratio_rate6h > (6 * 0.01)
        and service:iam_login_slow:ratio_rate30m > (6 * 0.01)
    )
  labels:
    severity: critical
    service: iam
  annotations:
    summary: "iam 登录延迟错误预算快速消耗"
    description: "Login 耗时超过 500ms 的比例为 {{ $value | humanizePercentage }}：1h/5m 超过 99% 目标的 14.4 倍或 6h/30m 超过 6 倍预算消耗速率"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-login-latency-budget-burn.md"
- alert: IotIamLoginLatencyBudgetBurn
  expr: |
    (
      service:iam_login_slow:ratio_rate1d > (3 * 0.01)
        and service:iam_login_slow:ratio_rate2h > (3 * 0.01)
    )
    or
    (
      service:iam_login_slow:ratio_rate3d > (1 * 0.01)
        and service:iam_login_slow:ratio_rate6h > (1 * 0.01)
    )
  labels:
    severity: warning
    service: iam
  annotations:
    summary: "iam 登录延迟错误预算持续消耗"
    description: "Login 耗时超过 500ms 的比例为 {{ $value | humanizePercentage }}：1d/2h 超过 99% 目标的 3 倍或 3d/6h 超过 1 倍预算消耗速率"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-login-latency-budget-burn.md"
```

## 2. 含义

- critical：超过 500ms 的登录占比在 1 小时内约 14% 以上或 6 小时内约 6% 以上，需要立即处理；warning：1 天内约 3% 以上或 3 天内 1% 以上，需要在工作时间内处理。
- 登录的固定开销是一次 argon2id（30～50ms·核）加少量数据库读写与约 3 次 Valkey 调用，正常 P99 远低于 500ms。
- 常见原因：
  - Valkey 降级：每次 Valkey 调用固定耗时约 250ms，一次登录约 1 秒（设计 §8.5），见 [IotIamValkeyFallback](iot-iam-valkey-fallback.md)。
  - argon2id 并发排队或 CPU 限流，见 [IotIamPasswordHashSaturation](iot-iam-password-hash-saturation.md)。
  - PostgreSQL 慢查询、锁等待或连接池等待。
  - 登录成功时 `NeedsRehash` 触发重新哈希（argon2id 参数上调后的一段时间内）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 登录变慢，接近调用方 5 秒超时时转为失败 | 登录 P99 |
| 设备 | 无 | — |
| 数据 | 无 | — |
| 外部系统 | 集成客户端超时 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟 | 值班电话 / IM，同时通知服务负责人 |
| warning | 30 分钟 | 4 小时 | 值班 IM |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"Valkey 是否降级"}
  B -->|是| C["IotIamValkeyFallback"]
  B -->|否| D{"argon2id 耗时或并发是否升高"}
  D -->|是| E["IotIamPasswordHashSaturation"]
  D -->|否| F{"数据库事务耗时是否升高"}
  F -->|是| G["排查慢查询与锁等待"]
  F -->|否| H["按慢 trace 逐段定位"]
```

1. **耗时拆分**：

   ```promql
   histogram_quantile(0.99, sum by (le) (rate(grpc_server_handling_seconds_bucket{grpc_service="iot.iam.v1.AuthService", grpc_method="Login"}[5m])))
   histogram_quantile(0.99, sum by (le, result) (rate(iot_iam_login_duration_seconds_bucket[5m])))
   histogram_quantile(0.99, sum by (le, op) (rate(iot_iam_password_hash_duration_seconds_bucket[5m])))
   sum by (component) (rate(iot_iam_valkey_fallbacks_total[5m]))
   histogram_quantile(0.99, sum by (le) (rate(iot_db_tx_duration_seconds_bucket{service="iam"}[5m])))
   ```

2. **慢 trace**（Tempo；`iot_iam_login_duration_seconds` 带 exemplar，可从看板直接跳转）：

   ```traceql
   { resource.service.name = "iam" && name = "iam.Login" && duration > 500ms }
   ```

3. **数据库**：本地以 `iam_ro` 账号查看 `pg_stat_activity` 中的等待与长事务。

## 6. 处置

### 6.1 缓解

- Valkey 降级：恢复 Valkey 或消除延迟来源；降级期间延迟是预期行为，不要缩短或放宽 250ms 上限。
- argon2id：扩容副本或在入口限制攻击流量。
- 数据库：终止异常长事务，处理锁等待。

### 6.2 修复

- 按根因修复；argon2id 参数在 P5 压测后按「单次 ≤ 100ms」复核。

### 6.3 回滚

- 发布引起的退化：回滚应用版本，不执行 down 迁移。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | critical 5 分钟内确认，warning 30 分钟内确认 |
| 2 | iam 服务负责人 | critical 15 分钟内未缓解 | 接到通知后 15 分钟内响应 |
| 3 | 架构组 | critical 30 分钟内未缓解，或需要调整容量 | 接到通知后 30 分钟内响应 |

## 8. 事后

- 记录本次消耗的错误预算；critical 事件在 5 个工作日内完成复盘。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §8.5、§12（容量）、§15（SLO）
- SLO 规格：`deploy/observability/slo/iam.yaml`；告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
- [可观测性规范](../../../standards/observability.md) §6.2
