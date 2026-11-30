# Runbook：IotIamRefreshReuseSpike

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamRefreshReuseSpike`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/iam`（部署单元：iam） |
| 严重级别 | warning |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组；确认为令牌窃取时转安全值班 |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）刷新结果面板 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

```yaml
- alert: IotIamRefreshReuseSpike
  expr: sum(rate(iot_iam_token_refresh_total{result="reused"}[5m])) > 0.5
  for: 10m
  labels:
    severity: warning
    service: iam
  annotations:
    summary: "iam refresh token 重放激增"
    description: "refresh token 重放（reused）速率为 {{ $value | humanize }} 次/秒，已持续 10 分钟，可能存在令牌窃取"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-refresh-reuse-spike.md"
```

## 2. 含义

- 触发条件：被判定为重放（`reused`）的刷新请求超过 0.5 次/秒，持续 10 分钟。
- 判定规则（设计 §6.2）：refresh token 每次刷新代数加 1；提交比当前代数更旧的令牌，或在 `refresh.reuse_grace`（默认 5 秒）宽限期之外提交上一代令牌，即为重放。iam 以 `system:iam` 吊销整个会话（发布 `token.revoked`），写一条 `refresh_token_reused` 登录日志，返回 `REFRESH_TOKEN_REUSED`。
- 常见原因：refresh token 被窃取后由攻击者与合法客户端交替使用；客户端并发刷新（多个标签页或重试逻辑）超出宽限期；客户端未持久化新令牌，重启后用旧令牌刷新。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 被吊销会话的用户需要重新登录 | 登录日志 `event = refresh_token_reused` 按租户分布 |
| 设备 | 无 | — |
| 数据 | 无；吊销经 outbox 传播到 apigw | `iot_iam_sessions_revoked_total` |
| 外部系统 | 使用该会话的集成客户端中断 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 值班 IM |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"重放是否集中在少数用户"}
  B -->|是| C{"同一会话的重放来自不同 IP 或 UA 吗"}
  C -->|是| D["疑似令牌窃取<br/>转安全值班"]
  C -->|否| E["客户端并发刷新或未保存新令牌<br/>联系客户端负责人"]
  B -->|否| F{"是否刚发布客户端或 iam"}
  F -->|是| G["评估回滚"]
  F -->|否| H["检查 refresh 密钥与宽限配置"]
```

1. **确认范围**：

   ```promql
   sum by (result) (rate(iot_iam_token_refresh_total[5m]))
   sum by (reason) (rate(iot_iam_sessions_revoked_total[5m]))
   ```

2. **按用户与来源定位**：租户审计管理员调用 `AuditService.ListLoginLogs`，过滤 `event = "REFRESH_TOKEN_REUSED"`，按 `username`、`client_ip`、`user_agent`、`session` 分组；同一会话的重放与正常刷新来自不同 IP 或客户端时，按令牌窃取处置。
3. **日志定位**（Loki）：

   ```logql
   {service_name="iam"} | method="/iot.iam.v1.AuthService/RefreshToken" | error_reason="REFRESH_TOKEN_REUSED"
   ```

4. **查看最近变更**：客户端发布、iam 发布、`refresh.reuse_grace` 或 `refresh.keys` 的配置变更。

## 6. 处置

### 6.1 缓解

- 重放触发时会话已被吊销，攻击者持有的 refresh token 不再可用；已签发的访问令牌在 apigw 收到 `token.revoked` 后失效（最长不超过访问令牌有效期 15 分钟）。
- 疑似窃取：通知安全值班；由租户管理员对受影响用户执行 `ResetUserPassword` 与 `ForceLogoutUser`，排查终端是否被入侵。
- 客户端并发刷新：联系客户端负责人改为单飞刷新（同一会话同一时刻只发一个刷新请求）并持久化新令牌。不要通过调大 `refresh.reuse_grace` 缓解（上限 30 秒，调大会延长窃取令牌的可用窗口）。

### 6.2 修复

- 客户端缺陷：修复刷新逻辑后观察 `reused` 回落。
- 令牌窃取：按安全事件处理，查明泄露途径（日志、终端、代理）。

### 6.3 回滚

- iam 发布引起时回滚应用版本；`refresh.keys` 必须保留新旧两版（见 [密钥轮换](key-rotation.md)），否则回滚后旧 kid 的令牌全部判为无效。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | iam 服务负责人 | 4 小时内未缓解 | 接到通知后 15 分钟内响应 |
| 3 | 安全值班 | 疑似令牌窃取 | 立即通知 |
| 4 | 仓库所有者 | 多租户受影响或确认账号被攻破 | 立即通知；同时按安全策略处理 |

## 8. 事后

- 关闭告警前确认 `reused` 速率持续 30 分钟低于阈值。
- 令牌窃取按安全事件复盘；客户端缺陷登记到对应客户端的改进项。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §6.2（刷新与重放检测）、§6.3（吊销传播）、§15
- 告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
- [可观测性规范](../../../standards/observability.md)
- [安全策略](../../../../SECURITY.md)
