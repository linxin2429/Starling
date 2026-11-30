# Runbook：IotIamPlatformLoginFailures

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamPlatformLoginFailures`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/iam`（部署单元：iam） |
| 严重级别 | warning（带 `team: security`，由 Alertmanager 送安全值班） |
| 负责人 | iam 服务负责人；平台审计管理员 |
| 值班组 | 安全值班 |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）登录结果面板 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

```yaml
- alert: IotIamPlatformLoginFailures
  expr: sum by (result) (increase(iot_iam_login_attempts_total{platform="true", result=~"failed|locked"}[5m])) > 0
  labels:
    severity: warning
    service: iam
    team: security
  annotations:
    summary: "平台租户登录失败或锁定"
    description: "最近 5 分钟平台租户登录结果 {{ $labels.result }} 新增 {{ $value | humanize }} 次；平台租户无 MFA，按补偿控制由安全值班核查"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-platform-login-failures.md"
```

## 2. 含义

- 触发条件：平台租户出现口令错误（`failed`，含库内锁定期内被拒的尝试）或命中锁标记（`locked`）。这两个序列在 iam 启动时预先输出为 0，第一次失败也能被 `increase()` 捕获。
- 阈值依据：管理员 MFA 偏差的补偿控制（设计 §14）：平台账号只凭口令登录，任何失败都可能是针对平台账号的猜测；平台租户锁定策略被收紧为最多 5 次失败、锁定 ≥ 30 分钟、验证码 `ALWAYS`。
- 常见原因：管理员输错口令；口令过期后用旧口令重试；针对平台账号的暴力破解。
- 不含 `unavailable`：Valkey 降级时平台租户登录一律 `UNAVAILABLE`，见 [IotIamValkeyFallback](iot-iam-valkey-fallback.md)。白名单之外的尝试记为 `denied`，同样不在本告警内，可在第 5 节的查询中查看。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 平台管理员可能被锁定，暂时无法执行平台运维 | 登录日志 `failure_reason = locked` |
| 设备 | 无 | — |
| 数据 | 无 | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning（安全路由） | 30 分钟 | 4 小时 | 安全值班 IM |

本地开发环境不承诺响应时限；本地 Alertmanager 的安全值班 receiver 投递到 Mailpit。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["查平台租户登录日志<br/>登录名、IP、失败原因"]
  B --> C{"来源 IP 是否为运维网络"}
  C -->|是| D["联系管理员本人确认"]
  C -->|否| E["白名单可能过宽<br/>核对平台租户白名单"]
  D --> F{"本人在操作"}
  F -->|是| G["协助改密或解锁"]
  F -->|否| H["按攻击处置"]
  E --> H
```

1. **确认范围**：

   ```promql
   sum by (result) (increase(iot_iam_login_attempts_total{platform="true"}[1h]))
   ```

2. **登录日志**：平台审计管理员在平台租户调用 `AuditService.ListLoginLogs`，过滤 `result = "FAILED"` 与时间窗口，查看 `username`、`client_ip`、`failure_reason`（`bad_credentials`、`locked`、`captcha_invalid`、`ip_denied` 等）；对不存在的租户编码的探测也记在平台租户，`attempted_tenant_code` 给出被尝试的编码。
3. **核对白名单**：失败来自白名单内的陌生地址时，说明白名单过宽。白名单只拒绝前缀长度为 0 的条目，多个宽前缀（如 `0.0.0.0/1` 加 `128.0.0.0/1`）仍能覆盖全部地址，需要人工检查。

## 6. 处置

### 6.1 缓解

- 管理员本人输错：口令过期时走 `ChangeExpiredPassword`；已锁定且急需操作时，经身份确认后按 [break-glass 解锁](break-glass-unlock.md) 解锁。
- 攻击：收窄平台租户白名单（`UpdateSecurityPolicy`，或白名单误配导致无法登录时按 [平台租户白名单恢复](platform-allowlist-recovery.md)）；在入口封禁来源；锁定会自动到期（平台租户 ≥ 30 分钟），不要为方便而解锁被攻击的账号。

### 6.2 修复

- 攻击来源在白名单内：查明该网段为何可达，收窄白名单。

### 6.3 回滚

- 不涉及发布回滚。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 安全值班 | 告警触发 | 30 分钟内确认 |
| 2 | 平台审计管理员 | 来源不明或持续失败 | 立即通知 |
| 3 | 仓库所有者 | 确认攻击，或攻击来源位于白名单内 | 立即通知；同时按安全策略处理 |

## 8. 事后

- 每条告警都要有确认结论，纳入每周 [padm 操作复核](platform-admin-review.md)。
- 确认攻击时按安全事件复盘。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §6.1（登录）、§14（补偿控制）
- 关联告警：[IotIamPlatformAdminLogin](iot-iam-platform-admin-login.md)、[IotIamLoginFailureSpike](iot-iam-login-failure-spike.md)
- 告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`；路由：`deploy/observability/alertmanager/alertmanager.yaml`（`team="security"`）
- [安全策略](../../../../SECURITY.md)
