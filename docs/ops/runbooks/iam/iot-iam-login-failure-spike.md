# Runbook：IotIamLoginFailureSpike

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamLoginFailureSpike`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/iam`（部署单元：iam） |
| 严重级别 | warning |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）登录结果与耗时面板 |
| 关联 SLO | 无（登录可用性见 [IotIamLoginAvailabilityBudgetBurn](iot-iam-login-availability-budget-burn.md)） |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

```yaml
- alert: IotIamLoginFailureSpike
  expr: |
    (
      sum(rate(iot_iam_login_attempts_total{result=~"failed|locked|captcha_invalid"}[5m]))
        / sum(rate(iot_iam_login_attempts_total[5m]))
    ) > 0.5
    and sum(rate(iot_iam_login_attempts_total{result=~"failed|locked|captcha_invalid"}[5m])) > 5
  for: 10m
  labels:
    severity: warning
    service: iam
  annotations:
    summary: "iam 登录失败激增"
    description: "最近 5 分钟登录失败（failed / locked / captcha_invalid）占比 {{ $value | humanizePercentage }} 且超过 5 次/秒，已持续 10 分钟，可能是撞库或口令爆破"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-login-failure-spike.md"
```

## 2. 含义

- 触发条件：5 分钟窗口内凭据类失败（`failed`、`locked`、`captcha_invalid`）占全部登录尝试的一半以上，失败量超过 5 次/秒，持续 10 分钟。
- 阈值依据：设计 §12 的登录峰值约 50 次/秒，正常输错口令的占比远低于 50%；同时要求绝对量，避免低流量时少量失败误报。
- 常见原因：撞库或暴力破解；某租户批量改密或策略收紧（口令过期、IP 白名单）后客户端仍用旧凭据重试；客户端或集成脚本配置了错误口令并循环重试。
- `unavailable`、`rate_limited` 不计入本告警：前者见 SLO 告警与 [IotIamValkeyFallback](iot-iam-valkey-fallback.md)，后者说明限流已在起作用。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 被攻击租户的用户可能被锁定（锁定最长 4 小时），合法用户需要验证码 | 登录日志按租户与 `failure_reason` 统计 |
| 设备 | 无（设备不经 iam 登录） | — |
| 数据 | 无数据丢失；登录日志写入量上升 | `iot_iam_login_attempts_total` |
| 外部系统 | 攻击期间 argon2id 消耗 CPU，可能连带触发 [IotIamPasswordHashSaturation](iot-iam-password-hash-saturation.md) | `iot_iam_password_hash_inflight` |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 值班 IM |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"失败集中在平台租户吗"}
  B -->|是| C["同时按 IotIamPlatformLoginFailures 处置<br/>通知安全值班"]
  B -->|否| D{"来源 IP 是否集中"}
  D -->|是| E["撞库或暴力破解<br/>入口限流或封禁来源"]
  D -->|否| F{"是否集中在一个租户或一个登录名"}
  F -->|是| G["联系租户管理员<br/>核实批量改密或客户端配置"]
  F -->|否| H["检查最近发布与策略变更"]
  C --> I["观察失败率回落"]
  E --> I
  G --> I
  H --> I
```

1. **确认范围**：打开看板 `iot-iam` 的登录结果面板，按 `result` 与 `platform` 拆分：

   ```promql
   sum by (result, platform) (rate(iot_iam_login_attempts_total[5m]))
   sum(rate(iot_iam_login_db_locked_total[5m]))
   sum by (result) (rate(iot_ratelimit_requests_total{limiter="iam_auth"}[5m]))
   ```

2. **按租户与来源定位**：iam 指标不带租户标签，用登录日志定位。平台审计管理员调用 `AuditService.ListLoginLogs`（`GET /api/v1/loginLogs`），过滤 `result = "FAILED"` 与最近 1 小时的 `occur_time`，看 `client_ip`、`username`、`failure_reason` 的分布；平台租户的日志中 `attempted_tenant_code` 记录了对不存在租户编码的探测。
3. **日志定位**（Loki；slog 字段是 structured metadata，可直接过滤）：

   ```logql
   sum by (error_reason) (count_over_time({service_name="iam"} | method="/iot.iam.v1.AuthService/Login" [15m]))
   {service_name="iam"} | method="/iot.iam.v1.AuthService/Login" | error_reason!=""
   ```

4. **查看最近变更**：`make changes`、发布记录；确认是否有租户刚收紧了口令或 IP 白名单策略（审计中 `resource_type` 为 `iam.iot/SecurityPolicy` 的记录）。

## 6. 处置

### 6.1 缓解

- 来源 IP 集中：在入口（apigw / WAF）对来源限流或封禁。iam 自身已对 IP、登录名与不可信来源做 GCRA 限流（`login.ip_limit`、`login.user_limit`、`login.untrusted_limit`），并按失败次数触发验证码与锁定，不要为缓解而放宽这些限制。
- 单租户批量失败：联系租户管理员核实是否刚批量重置口令或收紧策略；必要时由租户管理员在控制台解锁（`UnlockUser`）。
- 合法用户被锁定且业务受阻：按 [break-glass 解锁](break-glass-unlock.md) 逐个解锁，先确认身份。

### 6.2 修复

- 撞库：通知受影响租户强制改密（`ResetUserPassword`）并核查成功登录的会话，可疑会话用 `ForceLogoutUser` 下线。
- 客户端配置错误：由租户修正凭据后观察失败率回落。

### 6.3 回滚

- 若由 iam 发布引起（例如口令校验或策略解析缺陷导致合法口令被拒），回滚应用版本；数据库迁移只前滚，不执行 down 迁移。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | iam 服务负责人 | 4 小时内未缓解，或需要判断是否为攻击 | 接到通知后 15 分钟内响应 |
| 3 | 安全值班 | 确认为撞库 / 暴力破解，或涉及平台租户 | 立即通知 |
| 4 | 仓库所有者 | 疑似账号已被攻破 | 立即通知；同时按安全策略处理 |

## 8. 事后

- 关闭告警前确认失败率持续 30 分钟低于阈值。
- 确认为攻击时，记录攻击来源、受影响租户与账号、处置动作，按安全事件复盘。
- 误报或噪声：调整阈值或 `for`，并在改动记录中说明。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §6.1（登录）、§13、§14（用户枚举与定时攻击）、§15
- 告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
- [可观测性规范](../../../standards/observability.md)、[日志规范](../../../standards/logging.md)
- [安全策略](../../../../SECURITY.md)
