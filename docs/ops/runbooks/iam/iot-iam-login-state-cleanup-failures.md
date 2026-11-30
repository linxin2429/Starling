# Runbook：IotIamLoginStateCleanupFailures

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamLoginStateCleanupFailures`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/iam`（部署单元：iam） |
| 严重级别 | warning |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）依赖面板 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

```yaml
- alert: IotIamLoginStateCleanupFailures
  expr: increase(iot_iam_login_state_cleanup_failures_total[15m]) > 0
  labels:
    severity: warning
    service: iam
  annotations:
    summary: "iam 被删用户的登录状态清理失败"
    description: "实例 {{ $labels.instance }} 最近 15 分钟有 {{ $value | humanize }} 次删除用户后清理 Valkey 登录失败计数 / 锁标记失败，该登录名在 TTL 内仍受锁定"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-login-state-cleanup-failures.md"
```

## 2. 含义

- 触发条件：`DeleteUser` 提交后，删除 Valkey 中该登录名的失败计数（`iot:iam:lf:*`）与锁标记（`iot:iam:lk:*`）失败。用户删除本身已成功，清理失败只记指标与日志。
- 阈值依据：清理的目的是让复用该登录名的新用户不继承旧用户的锁定状态；任何一次失败都意味着新用户可能在一段时间内被锁。
- 常见原因：Valkey 不可用或单次调用超过 250ms（与 [IotIamValkeyFallback](iot-iam-valkey-fallback.md) 同时出现）；Valkey ACL 中 iam 用户缺少 `DEL` 权限或 key 前缀授权。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 被删除用户的登录名若立即被新用户复用，新用户在锁标记 TTL 内登录返回锁定（最长 4 小时，与锁定时长一致） | 新用户登录日志 `failure_reason = locked` |
| 设备 | 无 | — |
| 数据 | 无；残留键都带 TTL，会自行过期 | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 值班 IM |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"是否同时有 Valkey 降级或 Valkey 告警"}
  B -->|是| C["先恢复 Valkey"]
  B -->|否| D["检查 Valkey ACL LOG"]
  C --> E{"被删登录名是否已被复用"}
  D --> E
  E -->|是| F["UnlockUser 或 iam user unlock 清除"]
  E -->|否| G["等待键按 TTL 过期"]
```

1. **确认范围**：

   ```promql
   sum(increase(iot_iam_login_state_cleanup_failures_total[1h]))
   sum by (component) (increase(iot_iam_valkey_fallbacks_total[1h]))
   redis_up
   ```

2. **日志定位**（Loki）：清理失败记一条 WARN 日志，带被删用户的 `user_id` 与 Valkey 错误（不含登录名明文）：

   ```logql
   {service_name="iam"} |= "删除用户后清除登录状态失败"
   ```

   由 `user_id` 经 `GetUser` 查不到已删除用户；如需知道登录名，在该租户的审计中按 `resource_name = "users/<user_id>"`、`action = "deleted"` 查看删除记录的前值。

3. **检查 Valkey ACL**（本地）：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env exec valkey sh -c \
     'valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" ACL LOG 10'
   ```

## 6. 处置

### 6.1 缓解

- Valkey 不可用：按 [IotInfraValkeyDown](../infra/iot-infra-valkey-down.md) 恢复。
- 不需要逐个清理：残留键按 TTL 自行过期（失败计数为锁定策略的统计窗口，锁标记为锁定时长，最长 4 小时）。
- 被删登录名已被新用户复用且新用户被锁：由租户管理员调用 `UnlockUser`（`POST /api/v1/users/{user}:unlock`），或按 [break-glass 解锁](break-glass-unlock.md) 执行 `iam user unlock --tenant <租户编码> --username <登录名>`。两者都会同时删除 `lk` / `lf` 键并清零库内锁定。

### 6.2 修复

- ACL 问题：修正 `deploy/valkey/start.sh`（iam 用户 `~iot:iam:* ~iot:rl:iam:*`）后重启 Valkey。

### 6.3 回滚

- 不涉及发布回滚。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | iam 服务负责人 | Valkey 正常但仍持续失败 | 接到通知后 15 分钟内响应 |

## 8. 事后

- 确认没有新用户因残留锁标记被误锁；必要时通知相关租户管理员。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §8.5（Valkey key）、§15
- 关联告警：[IotIamValkeyFallback](iot-iam-valkey-fallback.md)
- 告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
