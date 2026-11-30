# Runbook：IotIamValkeyFallback

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamValkeyFallback`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/iam`（部署单元：iam） |
| 严重级别 | warning |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）依赖面板 |
| 关联 SLO | 无（降级期间登录延迟上升，可能连带触发 [登录延迟 SLO](iot-iam-login-latency-budget-burn.md)） |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

```yaml
- alert: IotIamValkeyFallback
  expr: sum by (component) (rate(iot_iam_valkey_fallbacks_total[5m])) > 0
  for: 5m
  labels:
    severity: warning
    service: iam
  annotations:
    summary: "iam Valkey 降级"
    description: "{{ $labels.component }} 因 Valkey 不可用或超时持续降级（{{ $value | humanize }} 次/秒），平台租户与需要验证码的登录 fail closed，进程内限额降为正常的 1/5"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-valkey-fallback.md"
```

## 2. 含义

- 触发条件：认证路径的 Valkey 调用失败或单次超过 250ms，iam 改用进程内状态，且降级持续 5 分钟。`component` 为 `rate_limit`（登录、验证码、刷新的限流）或 `login_state`（失败计数、锁标记、验证码）。零星的偶发降级不足以触发告警，但仍会让个别平台租户登录返回 `UNAVAILABLE`（见下文「偶发延迟」），用第 5 节的查询观察。
- 这是观测 Valkey 降级的唯一信号：iam 不把 Valkey 计入 `/readyz`，降级期间实例保持就绪（设计 §15）。
- 常见原因：Valkey 宕机或重启；Valkey 偶发延迟超过 250ms（fork 持久化、大键、慢命令）；iam 的 Valkey 口令或 ACL 错误；网络抖动。

**降级期间的登录行为**（设计 §8.5、§13）：

| 场景 | 行为 |
|---|---|
| 平台租户登录 | 一律 fail closed，返回 `UNAVAILABLE` |
| 需要验证码的登录（`CaptchaPolicy = ALWAYS`，或 `AFTER_FAILURES` 且进程内计数达到阈值） | fail closed，返回 `UNAVAILABLE` |
| 其他租户登录 | 照常处理；失败计数改用进程内计数（每个实例独立，按登录名对称、LRU 上限 `login.degraded_counter_size`）；库内 `locked_until` 照常写入，锁定期内不论口令对错一律 `LOGIN_FAILED`，不会 fail open |
| 限流 | 改为进程内限额，额度为正常值的 1/`login.degraded_divisor`（默认 1/5），容易触发 `rate_limited` |
| 验证码 | 无法生成与校验 |

**降级期间的延迟**：每次认证路径的 Valkey 调用都被 250ms 截断，一次登录约 3 次调用，服务端约 1 秒；客户端对 `UNAVAILABLE` 重试 3 次合计约 2.75 秒，仍在调用方 5 秒超时之内。Valkey 恢复后下一次调用即回到正常路径，无需重启。

**偶发延迟**：Valkey 单次延迟超过 250ms 也会让该次调用降级。此时平台租户登录与需要验证码的登录会偶发返回 `UNAVAILABLE`，而 Valkey 本身看起来是健康的。这是为了在 Valkey 故障时仍在调用方超时之前返回而作的取舍。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 平台管理员无法登录；开启了验证码的租户用户无法登录；其他租户登录变慢、更容易被限流 | `iot_iam_login_attempts_total{result="unavailable"}`、`{result="rate_limited"}` |
| 设备 | 无 | — |
| 数据 | 进程内计数在实例间不共享、重启即丢失，降级期间锁定判定更宽松（库内锁定仍兜底）；Valkey 恢复后旧的 Valkey 计数继续生效 | `iot_iam_login_db_locked_total` |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时；平台管理员需要紧急登录时立即处理 | 值班 IM |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"Valkey 是否可用 redis_up"}
  B -->|否| C["按 IotInfraValkeyDown 恢复 Valkey"]
  B -->|是| D{"降级是持续的还是偶发的"}
  D -->|持续| E["检查 iam 的 Valkey 口令与 ACL"]
  D -->|偶发| F["检查 Valkey 延迟<br/>fork / 慢命令 / 大键"]
  C --> G["确认降级计数停止增长"]
  E --> G
  F --> G
```

1. **确认范围与模式**：

   ```promql
   sum by (component) (rate(iot_iam_valkey_fallbacks_total[5m]))
   sum by (result, platform) (rate(iot_iam_login_attempts_total[5m]))
   redis_up
   histogram_quantile(0.99, sum by (le) (rate(iot_iam_login_duration_seconds_bucket[5m])))
   ```

   降级计数持续增长说明 Valkey 不可用；零星出现、与 Valkey 的 fork 或慢日志时间吻合说明是偶发延迟。
2. **日志定位**（Loki）：fail closed 返回的 `UNAVAILABLE` 以首次降级的 Valkey 错误为原因，边界日志中可以看到具体失败的命令与原因：

   ```logql
   {service_name="iam"} | method="/iot.iam.v1.AuthService/Login" | code="Unavailable"
   ```

3. **检查 Valkey 延迟与 ACL**（本地）：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env exec valkey sh -c \
     'valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" LATENCY LATEST'
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env exec valkey sh -c \
     'valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" SLOWLOG GET 10'
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env exec valkey sh -c \
     'valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" INFO persistence'
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env exec valkey sh -c \
     'valkey-cli --no-auth-warning -a "$IOT_VALKEY_PASSWORD" ACL LOG 10'
   ```

## 6. 处置

### 6.1 缓解

- Valkey 不可用：按 [IotInfraValkeyDown](../infra/iot-infra-valkey-down.md) 恢复。恢复后 iam 自动回到正常路径。
- 平台管理员在降级期间需要紧急登录：只能先恢复 Valkey，平台租户登录在降级时不提供旁路（MFA 偏差的补偿控制，设计 §14）。若是偶发延迟导致的 `UNAVAILABLE`，客户端重试通常即可成功；持续失败时消除 Valkey 延迟来源（推迟 BGSAVE / AOF 重写、清理大键、排查慢命令）。
- 口令或 ACL 错误：核对 iam 的 `cache.username`（`iam`）与 `IOT_IAM_CACHE__PASSWORD_FILE` 指向的 secret，与 `deploy/valkey/start.sh` 中 iam 用户（`~iot:iam:* ~iot:rl:iam:*`）一致。
- 不要为缓解而放宽 250ms 上限或把 Valkey 计入就绪：前者会让 Valkey 故障时登录超过调用方超时，后者会让整个 iam 下线。

### 6.2 修复

- 偶发延迟频繁出现：调整 Valkey 持久化策略或内存，或评估 Valkey 的部署规格；记录在容量与可靠性改进项中。

### 6.3 回滚

- 若由 iam 或 Valkey 的配置变更引起，回滚该变更。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | 平台基础设施组 | Valkey 不可用或延迟持续 | 接到通知后 15 分钟内响应 |
| 3 | iam 服务负责人 | Valkey 正常但仍降级 | 接到通知后 15 分钟内响应 |

## 8. 事后

- 确认降级计数停止增长并持续观察 30 分钟。
- 偶发延迟的来源与频率写入复盘，评估是否需要调整 Valkey 部署。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §8.5（Valkey key 与降级）、§13（失败模式）、§14（补偿控制）
- 关联告警：[IotIamLoginStateCleanupFailures](iot-iam-login-state-cleanup-failures.md)、[IotInfraValkeyDown](../infra/iot-infra-valkey-down.md)
- 告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
