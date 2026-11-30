# Runbook：IotIamLoginAvailabilityBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamLoginAvailabilityBudgetBurn`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致；快速燃烧与慢速燃烧两条规则同名） |
| 所属服务 | `services/iam`（部署单元：iam，`AuthService.Login`） |
| 严重级别 | critical（1h / 5m 或 6h / 30m 窗口）、warning（1d / 2h 或 3d / 6h 窗口） |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）RED 与登录面板 |
| 关联 SLO | 登录可用性：30 天内非服务端错误的 `Login` 占比 ≥ 99.9%（Sloth 规格 `deploy/observability/slo/iam.yaml`） |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

SLI 的错误请求为 gRPC 状态码 `Unknown`、`Internal`、`Unavailable`、`DataLoss`、`DeadlineExceeded`（相当于 HTTP 5xx）；`LOGIN_FAILED` 等业务拒绝不计为错误。错误预算为 0.1%。窗口与燃烧率阈值取 Sloth 默认（google-30d）：critical 为 1h / 5m 超过 14.4 倍或 6h / 30m 超过 6 倍，warning 为 1d / 2h 超过 3 倍或 3d / 6h 超过 1 倍（多窗口多燃烧率，见 [可观测性规范](../../../standards/observability.md) §6.2）。仓库尚无 Sloth 生成工具链，以下规则手写（遗留 N-6）。

告警引用记录规则 `service:iam_login_errors:ratio_rate{5m,30m,1h,2h,6h,1d,3d}`（同一规则文件，OBS-90），各窗口只有区间不同，以 1h 为例：

```yaml
- record: service:iam_login_errors:ratio_rate1h
  expr: |
    sum(rate(grpc_server_handled_total{grpc_service="iot.iam.v1.AuthService", grpc_method="Login", grpc_code=~"Unknown|Internal|Unavailable|DataLoss|DeadlineExceeded"}[1h]))
      / sum(rate(grpc_server_handled_total{grpc_service="iot.iam.v1.AuthService", grpc_method="Login"}[1h]))
  labels:
    service: iam

- alert: IotIamLoginAvailabilityBudgetBurn
  expr: |
    (
      service:iam_login_errors:ratio_rate1h > (14.4 * 0.001)
        and service:iam_login_errors:ratio_rate5m > (14.4 * 0.001)
    )
    or
    (
      service:iam_login_errors:ratio_rate6h > (6 * 0.001)
        and service:iam_login_errors:ratio_rate30m > (6 * 0.001)
    )
  labels:
    severity: critical
    service: iam
  annotations:
    summary: "iam 登录可用性错误预算快速消耗"
    description: "Login 服务端错误比例为 {{ $value | humanizePercentage }}：1h/5m 超过 99.9% 目标的 14.4 倍或 6h/30m 超过 6 倍预算消耗速率（2～5 天耗尽 30 天预算）"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-login-availability-budget-burn.md"
- alert: IotIamLoginAvailabilityBudgetBurn
  expr: |
    (
      service:iam_login_errors:ratio_rate1d > (3 * 0.001)
        and service:iam_login_errors:ratio_rate2h > (3 * 0.001)
    )
    or
    (
      service:iam_login_errors:ratio_rate3d > (1 * 0.001)
        and service:iam_login_errors:ratio_rate6h > (1 * 0.001)
    )
  labels:
    severity: warning
    service: iam
  annotations:
    summary: "iam 登录可用性错误预算持续消耗"
    description: "Login 服务端错误比例为 {{ $value | humanizePercentage }}：1d/2h 超过 99.9% 目标的 3 倍或 3d/6h 超过 1 倍预算消耗速率（10～30 天耗尽 30 天预算）"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-login-availability-budget-burn.md"
```

## 2. 含义

- critical：按当前错误率 2～5 天耗尽 30 天的错误预算，需要立即处理。
- warning：按当前错误率 10～30 天耗尽预算（持续的低比例错误），需要在工作时间内处理。
- 常见原因（设计 §13）：
  - PostgreSQL 不可用或连接池耗尽：登录返回 `UNAVAILABLE`。
  - Valkey 降级：平台租户登录与需要验证码的登录 fail closed 返回 `UNAVAILABLE`（含 Valkey 偶发延迟超过 250ms 的情况），见 [IotIamValkeyFallback](iot-iam-valkey-fallback.md)。
  - argon2id 排队超过 2 秒返回 `UNAVAILABLE`，见 [IotIamPasswordHashSaturation](iot-iam-password-hash-saturation.md)。
  - 发布引入的缺陷（`Internal`）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 用户无法登录控制台或集成客户端无法获取令牌；已登录用户的访问令牌继续有效（≤ 15 分钟），刷新另行判断 | `sum by (grpc_code) (rate(grpc_server_handled_total{grpc_method="Login"}[5m]))` |
| 设备 | 无 | — |
| 数据 | 无 | — |
| 外部系统 | 依赖登录的自动化脚本失败 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟 | 值班电话 / IM，同时通知服务负责人 |
| warning | 30 分钟 | 4 小时 | 值班 IM |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["按 grpc_code 与登录结果拆分错误"]
  B --> C{"主要错误码"}
  C -->|Unavailable| D{"登录结果与依赖"}
  D -->|"Valkey 降级"| E["IotIamValkeyFallback"]
  D -->|"argon2id 排队"| F["IotIamPasswordHashSaturation"]
  D -->|"PostgreSQL"| G["恢复数据库或连接池"]
  C -->|"Internal / Unknown"| H{"近 1 小时是否有发布"}
  H -->|是| I["回滚"]
  H -->|否| J["按 trace 定位异常"]
  C -->|DeadlineExceeded| K["检查依赖延迟与超时"]
```

1. **拆分错误**：

   ```promql
   sum by (grpc_code) (rate(grpc_server_handled_total{grpc_service="iot.iam.v1.AuthService", grpc_method="Login"}[5m]))
   sum by (result, platform) (rate(iot_iam_login_attempts_total[5m]))
   sum by (component) (rate(iot_iam_valkey_fallbacks_total[5m]))
   max by (instance) (iot_iam_password_hash_inflight / iot_iam_password_hash_max_concurrency)
   sum by (result) (rate(iot_db_tx_total{service="iam"}[5m]))
   ```

2. **追踪与日志**：

   ```traceql
   { resource.service.name = "iam" && name = "iam.Login" && status = error }
   ```

   ```logql
   {service_name="iam"} | method="/iot.iam.v1.AuthService/Login" | level="ERROR"
   ```

3. **检查实例与依赖**：本地 `make ps`、`make logs S=iam`，`curl -s http://127.0.0.1:19091/readyz`（管理端口为 `.env` 中的 `IOT_IAM_ADMIN_PORT`）。

## 6. 处置

### 6.1 缓解

- 依赖故障：按对应 runbook 恢复 PostgreSQL / Valkey；Valkey 降级时平台租户登录不提供旁路。
- 容量不足：扩容 iam 副本。
- 发布缺陷：回滚（见 6.3）。

### 6.2 修复

- 按根因修复；新建改动记录 → 编码 → `make ci` → 补写记录 → 提交。

### 6.3 回滚

- 回滚应用版本，不执行 down 迁移；`jwt.keys` 与 `refresh.keys` 须保留新旧两版，才能跨版本回滚（设计 §18）。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | critical 5 分钟内确认，warning 30 分钟内确认 |
| 2 | iam 服务负责人 | critical 15 分钟内未缓解 | 接到通知后 15 分钟内响应 |
| 3 | 架构组 | critical 30 分钟内未缓解，或涉及跨服务依赖 | 接到通知后 30 分钟内响应 |
| 4 | 仓库所有者 | 多数租户无法登录超过 1 小时 | 立即通知 |

## 8. 事后

- 记录本次消耗的错误预算；预算耗尽时冻结 iam 的非修复类发布，直到预算恢复。
- critical 事件在 5 个工作日内完成复盘。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §13（失败模式）、§15（SLO）
- SLO 规格：`deploy/observability/slo/iam.yaml`；告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
- [可观测性规范](../../../standards/observability.md) §6.2
