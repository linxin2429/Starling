# Runbook：IotApigwOutboundTokenMissing

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwOutboundTokenMissing`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw） |
| 严重级别 | critical（`team: security`，路由到安全值班） |
| 负责人 | apigw 服务负责人、安全值班 |
| 值班组 | 安全值班组（本地投递到 Mailpit 的 `security-oncall@iot.local`） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「内部令牌签发」 |
| 关联 SLO | 无（这些请求返回 500，计入 [可用性 SLO](iot-apigw-availability-budget-burn.md)） |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwOutboundTokenMissing
  expr: increase(iot_apigw_outbound_token_errors_total[5m]) > 0
  labels:
    severity: critical
    service: apigw
    team: security
```

## 2. 含义

- 触发条件：apigw 向后端发起 gRPC 调用时，ctx 中既没有认证结果（用户或应用主体），也没有匿名标记，出站 TokenSource 拒绝签发内部令牌（设计 D3），请求以 500 `INTERNAL` 结束。
- 这是实现缺陷的信号：某条路由绕过了认证中间件（新增路由、处理链顺序变化、新的 handler 直接调用了生成的 gateway handler）。fail closed 保证了后端不会收到 apigw 服务主体或缺少主体的调用，因此没有越权发生，但该路由不可用。
- 为什么是安全告警：如果 fail closed 被改坏，同样的缺陷会让未认证请求以 apigw 的身份到达后端（STRIDE E）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 受影响路由全部返回 500 | 访问日志 `rpc`、`route` |
| 设备 | 无 | — |
| 数据 | 无（请求未到达后端） | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟（回滚） | 安全值班电话 / IM，同时通知 apigw 负责人 |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["日志中找出 audience 与路由"]
  B --> C{"近期是否发布 apigw"}
  C -->|是| D["回滚，按缺陷修复"]
  C -->|否| E["检查处理链与路由表构建"]
```

1. **日志**（Loki）：

   ```logql
   {service_name="apigw"} |= "出站调用缺少认证结果"
   {service_name="apigw"} | json | status = 500 | error_reason = "INTERNAL" | line_format "{{.route}} {{.rpc}} {{.auth}} {{.trace_id}}"
   ```

2. **追踪**：用 `trace_id` 在 Tempo 查看该请求经过的中间件 span，确认认证 span 是否存在。
3. **确认 fail closed 仍有效**：iam 侧不应出现来自 apigw 服务主体的对外服务调用；`iot_iam_internal_calls_total{caller="apigw"}` 只应有 `ResolveAccessKey` 与 `ListTenantStates`。

## 6. 处置

### 6.1 缓解

- 回滚 apigw 到上一个版本（apigw 无状态，回滚安全）。

### 6.2 修复

- 修复处理链或路由注册，补充 `server/server_integration_test.go` 中「绕过认证中间件时后端收不到 `x-iot-principal`」一类的用例，按正常流程发布。

### 6.3 回滚

```bash
helm -n <ns> rollback <release> <revision>
```

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 安全值班 | 告警触发 | 5 分钟内确认 |
| 2 | apigw 服务负责人 | 立即 | 接到通知后 15 分钟内响应 |

## 8. 事后

- critical 事件在 5 个工作日内完成无责复盘；确认测试已覆盖该路径。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §4（处理管线）、§13（STRIDE E）、§16（安全用例）
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
