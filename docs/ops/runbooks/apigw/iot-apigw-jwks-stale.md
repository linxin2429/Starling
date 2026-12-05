# Runbook：IotApigwJWKSStale

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwJWKSStale`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw） |
| 严重级别 | warning |
| 负责人 | apigw 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「JWKS 新鲜度」 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwJWKSStale
  expr: time() - max by (instance) (iot_authn_jwks_last_success_timestamp_seconds{service="apigw"}) > 3600
  for: 5m
  labels:
    severity: warning
    service: apigw
```

## 2. 含义

- 触发条件：某个 apigw 实例超过 1 小时没有成功拉取 iam 的 JWKS（正常每 10 分钟刷新一次，未知 kid 另外触发，最小间隔 30 秒）。从未成功时指标为 0，同样触发（此时实例也不会就绪）。
- 失败期间：已知 kid 的用户令牌继续验签；iam 轮换用户令牌密钥后，新 kid 的令牌返回 503；超过 24 小时缓存失效，全部用户令牌无法验签。
- 常见原因：iam 的 HTTP 端口（`/.well-known/jwks.json`）不可用；`jwks.url` 配置错误；网络策略阻断 apigw 到 iam:8080；iam 返回的 JWKS 解析失败。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 当前无影响；iam 轮换密钥或超过 24 小时后全部用户令牌不可用 | `iot_apigw_auth_requests_total{auth="jwt",result="unavailable"}` |
| 设备 | 无 | — |
| 数据 | 无 | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时（在 iam 下次密钥轮换之前） | 值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"iam JWKS 端点可访问吗"}
  B -->|否| C["恢复 iam HTTP 服务"]
  B -->|是| D{"apigw 容器内能访问吗"}
  D -->|否| E["检查网络策略与 jwks.url"]
  D -->|是| F["查 apigw 日志中的解析错误"]
```

1. **指标**：

   ```promql
   time() - max by (instance) (iot_authn_jwks_last_success_timestamp_seconds{service="apigw"})
   sum by (instance, result) (increase(iot_authn_jwks_fetches_total{service="apigw"}[1h]))
   ```

2. **端点**（本地；iam 的 HTTP 端口为宿主 18081）：

   ```bash
   curl -s http://127.0.0.1:18081/.well-known/jwks.json | jq '.keys[].kid'
   # apigw 北向也转发同一份公钥（客户端用）
   curl -s http://127.0.0.1:18082/.well-known/jwks.json | jq '.keys[].kid'
   ```

3. **日志**：`{service_name="apigw"} |~ "(?i)jwks"`。

## 6. 处置

### 6.1 缓解

- 恢复 iam 或修正网络与 `jwks.url`；恢复后下一次刷新（≤ 10 分钟）即更新，无需重启 apigw。
- 在问题解决前推迟 iam 的用户令牌密钥轮换（iam 的[密钥轮换](../iam/key-rotation.md) 要求新公钥先发布并被各验签方拉取）。

### 6.2 修复

- 配置错误按正常流程修复。

### 6.3 回滚

- 由发布引起时回滚 apigw 或 iam。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | iam 服务负责人 | JWKS 端点不可用 | 接到通知后 1 小时内响应 |

## 8. 事后

- 确认新鲜度回到 10 分钟以内。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §5.1、§7.2（JWKS）、§12（JWKS 拉取失败）
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
