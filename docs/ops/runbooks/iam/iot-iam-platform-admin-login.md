# Runbook：IotIamPlatformAdminLogin

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamPlatformAdminLogin`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/iam`（部署单元：iam） |
| 严重级别 | info（带 `team: security`，由 Alertmanager 送安全值班，不进入 info 黑洞路由） |
| 负责人 | iam 服务负责人；平台审计管理员 |
| 值班组 | 安全值班 |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）登录结果面板 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

```yaml
- alert: IotIamPlatformAdminLogin
  expr: increase(iot_iam_platform_admin_logins_total[5m]) > 0
  labels:
    severity: info
    service: iam
    team: security
  annotations:
    summary: "平台超级管理员登录"
    description: "实例 {{ $labels.instance }} 最近 5 分钟有 {{ $value | humanize }} 次平台超级管理员（padm）登录成功；按 MFA 补偿控制由安全值班核对登录来源"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-platform-admin-login.md"
```

## 2. 含义

- 触发条件：平台超级管理员（`padm`）登录成功。每次成功登录同时写一条告警级审计 `audit.iam.session.created`（`actor_tenant_id` 为平台租户）。
- 阈值依据：管理员 MFA 偏差（SEC-43，P4 前只凭口令登录）的补偿控制之一（设计 §14）：每次 `padm` 登录都要有人确认。
- 常见原因：计划内的平台运维（建租户、代租户处置）；首次引导后的改密登录；口令泄露后的非法登录。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 非法登录时，攻击者可代任一租户操作 | 该会话的审计记录 |
| 设备 | 间接：可修改租户下的设备相关权限 | — |
| 数据 | 无直接影响 | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| info（安全路由） | 当班内确认是否计划内 | 非计划内登录 30 分钟内完成会话处置 | 安全值班 IM |

本地开发环境不承诺响应时限；本地 Alertmanager 的安全值班 receiver 投递到 Mailpit。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"是否有对应的变更单或运维计划"}
  B -->|是| C["记录并关闭"]
  B -->|否| D["联系平台超级管理员本人确认"]
  D --> E{"本人确认"}
  E -->|是| F["补登记，提醒按流程报备"]
  E -->|"否或联系不上"| G["按账号被盗处置"]
  G --> H["强制下线并重置口令<br/>复核该会话的全部操作"]
```

1. **找到登录记录**：平台审计管理员在平台租户调用 `AuditService.ListLoginLogs`，过滤 `event = "LOGIN"`、`result = "SUCCEEDED"` 与告警时间窗口，确认登录名、`client_ip`、`user_agent` 与会话 ID。
2. **核对来源**：`client_ip` 必须落在平台租户登录白名单内（白名单之外会被拒绝）；确认 IP 属于预期的运维网络。
3. **查看该会话的操作**：在平台租户调用 `AuditService.ListAuditLogs`，按 `actor_id`（该管理员的用户 ID）与时间窗口过滤；代租户操作在平台租户中有副本（`tenant` 为被操作租户），可按 [padm 操作复核](platform-admin-review.md) 的步骤逐条查看。

## 6. 处置

### 6.1 缓解

- 非计划内且本人未确认：
  1. 吊销该会话（`SessionService.RevokeSession`）或强制下线（`UserService.ForceLogoutUser`）。没有其他可用的平台管理员时，用 `iam user unlock --tenant platform --username <登录名> --force-logout` 吊销其全部会话（见 [break-glass 解锁](break-glass-unlock.md)）。
  2. 重置口令，确认平台租户登录白名单没有被放宽（审计中 `resource_type = "iam.iot/SecurityPolicy"` 的记录）。
  3. 复核该会话期间的全部操作，评估受影响租户，按安全事件处理。

### 6.2 修复

- 查明口令泄露途径；P4 之前加强口令管理与登录来源控制（白名单收窄到运维跳板机）。

### 6.3 回滚

- 不涉及发布回滚；对非法操作逐项人工恢复（例如恢复被修改的角色、重新禁用被启用的用户），每一步都会写审计。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 安全值班 | 告警触发 | 当班内确认 |
| 2 | 平台审计管理员 | 无法联系管理员本人，或登录来源异常 | 立即通知 |
| 3 | 仓库所有者 | 确认非法登录 | 立即通知；同时按安全策略处理 |

## 8. 事后

- 每条告警都要有确认结论（计划内 / 已处置），纳入每周 [padm 操作复核](platform-admin-review.md)。
- 非法登录按安全事件复盘。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §14（管理员 MFA 偏差与补偿控制）
- 关联告警：[IotIamPlatformLoginFailures](iot-iam-platform-login-failures.md)
- 告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`；路由：`deploy/observability/alertmanager/alertmanager.yaml`（`team="security"`）
- [安全策略](../../../../SECURITY.md)
