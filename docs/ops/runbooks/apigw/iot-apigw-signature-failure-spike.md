# Runbook：IotApigwSignatureFailureSpike

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwSignatureFailureSpike`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw） |
| 严重级别 | warning（`team: security`，路由到安全值班） |
| 负责人 | apigw 服务负责人、安全值班 |
| 值班组 | 安全值班组（本地投递到 Mailpit 的 `security-oncall@iot.local`） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「签名失败与缓存失效」 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwSignatureFailureSpike
  expr: |
    sum(rate(iot_apigw_auth_requests_total{auth="aksk", result=~"signature_invalid|nonce_replayed"}[5m])) > 5
    and
    (
      sum(rate(iot_apigw_auth_requests_total{auth="aksk", result=~"signature_invalid|nonce_replayed"}[5m]))
        / sum(rate(iot_apigw_auth_requests_total{auth="aksk"}[5m]))
    ) > 0.2
  for: 10m
  labels:
    severity: warning
    service: apigw
    team: security
```

## 2. 含义

- 触发条件：AK/SK 请求中签名无效（`signature_invalid`）与 nonce 重放（`nonce_replayed`）合计超过 5 次/秒，且占全部 AK 请求的 20% 以上，持续 10 分钟。
- 可能的原因：SK 猜测（暴力尝试）；截获请求的重放；客户端 SDK 签名实现错误（升级 SDK 后签名覆盖范围不一致）；客户端在重试时复用了 nonce；代理改写了参与签名的头或查询串。
- `signature_expired`（时间戳超出 ±5 分钟，或早于纪元）不计入：它通常是客户端时钟漂移或纪元重置（见 [IotApigwRevocationEpochReset](iot-apigw-revocation-epoch-reset.md)）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 签名错误的调用方得到 401；攻击未必成功（SK 有 256 位熵） | 访问日志 `tenant_id`、`client_ip` |
| 设备 | 无 | — |
| 数据 | 重放被 nonce 拦截，未执行 | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 安全值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["按 tenant_id、user_id（应用）与 client_ip 统计失败"]
  B --> C{"集中在单个应用且来源 IP 是其常用地址"}
  C -->|是| D["客户端签名实现或代理改写<br/>联系租户"]
  C -->|否| E{"nonce_replayed 为主"}
  E -->|是| F["疑似截获重放<br/>评估 SK 泄露"]
  E -->|否| G["疑似 SK 猜测<br/>边界封禁来源"]
```

1. **指标**：

   ```promql
   sum by (result) (rate(iot_apigw_auth_requests_total{auth="aksk"}[5m]))
   ```

2. **来源**（Loki；访问日志中应用 ID 在 `user_id`，不记录 AK 与签名）：

   ```logql
   topk(20, sum by (tenant_id, user_id, client_ip, error_reason) (count_over_time({service_name="apigw"} | json | auth = "aksk" | error_reason =~ "SIGNATURE_INVALID|NONCE_REPLAYED" [15m])))
   ```

## 6. 处置

### 6.1 缓解

- 客户端实现问题：联系租户修复 SDK 或代理配置。
- 截获重放或疑似 SK 泄露：按 iam 的 [SK 泄露处置](../iam/access-key-leak.md) 禁用或删除该 AK，通知租户轮换。
- SK 猜测：在边界封禁来源 IP；必要时由租户禁用被针对的应用。

### 6.2 修复

- 调查结论写入安全复盘；属于 SDK 缺陷的修复 SDK。

### 6.3 回滚

- 不涉及。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 安全值班 | 告警触发 | 30 分钟内确认 |
| 2 | 租户联系人 | 单个应用的实现问题或疑似泄露 | 当日 |
| 3 | 仓库所有者 | 确认 SK 泄露或大规模攻击 | 立即；按安全策略处理 |

## 8. 事后

- 记录来源、应用与处置；确认失败比例回落。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §5.2、§13（STRIDE S）
- [安全策略](../../../../SECURITY.md)、[SK 泄露处置](../iam/access-key-leak.md)
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
