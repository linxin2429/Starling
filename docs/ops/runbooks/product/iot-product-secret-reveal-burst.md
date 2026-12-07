# Runbook：IotProductSecretRevealBurst

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProductSecretRevealBurst`（与 `deploy/observability/prometheus/rules/product.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/product`（部署单元：product，`ProductService.RevealProductSecret`） |
| 严重级别 | info（`team: security`，送安全值班） |
| 负责人 | product 服务负责人 |
| 值班组 | 安全值班（本地开发环境不设值班，投递到 Mailpit 的 `security-oncall@iot.local`） |
| 看板 | Grafana「IoT 平台 / 产品与物模型 product」（UID `iot-product`）「密钥查看与重置（1 小时）」 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-07 随 0055 编写） |

## 1. 告警定义

```yaml
- alert: IotProductSecretRevealBurst
  expr: sum(increase(iot_product_secret_operations_total{op="reveal"}[1h])) > 20
  labels:
    severity: info
    service: product
    team: security
  annotations:
    summary: "productSecret 查看次数异常"
    runbook_url: "docs/ops/runbooks/product/iot-product-secret-reveal-burst.md"
```

## 2. 含义

- `productSecret` 的明文只在 `ResetProductSecret` 与 `RevealProductSecret` 的专用响应中出现，两者只允许用户主体，每次查看都在审计提交后才返回明文（设计 §6.6）。正常情况下查看是低频的人工操作。
- 1 小时超过 20 次可能是：账号被盗后批量导出密钥；脚本化的批量运维（应改用专门的分发流程）；用户令牌在业务服务之间透传后被重放（设计 §14「已知缺口」：被攻破的业务服务在 60 秒内可以用拿到的用户令牌调用查看接口）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 若为恶意查看，泄露的密钥可用于抢注未激活的设备 | 审计中的操作者与调用来源 |
| 设备 | 未激活设备有被抢注的风险 | `IotProductSignatureFailureSpike` 与注册日志 |
| 数据 | 无 | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| info（安全） | 1 个工作日 | 按复核结论 | 安全值班邮件 |

## 5. 排查步骤

1. **查看次数**：

   ```promql
   sum by (op) (increase(iot_product_secret_operations_total[1h]))
   ```

2. **审计复核**（经 apigw 以有 `iam:auditLog:read` 权限的账号查询；平台副本见 [padm 操作每周复核](../iam/platform-admin-review.md)）：

   ```bash
   curl -sG http://127.0.0.1:18082/api/v1/auditLogs -H "Authorization: Bearer ${TOKEN}" \
     --data-urlencode 'filter=source = "product" AND action = "secret_revealed"'
   ```

   逐条核对操作者（`actorId`）、调用来源（客户端 IP、经 apigw 还是服务间透传）与涉及的产品。

## 6. 处置

### 6.1 缓解

- 账号被盗：在 iam 中禁用该用户并强制下线（吊销 5 秒内在 apigw 生效）；通知租户重置涉及的产品密钥。
- 透传重放：排查令牌来源的服务，按 [IotProductInternalCallsDenied](iot-product-internal-calls-denied.md) 的横向移动流程处置。
- 合法的批量运维：与租户确认后关闭告警，建议改用一次性的分发流程。

### 6.2 修复

- 按复核结论处理；涉及的产品逐个 `ResetProductSecret`。

### 6.3 回滚

- 不适用。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 安全值班 | 告警触发 | 1 个工作日内复核 |
| 2 | 租户管理员 | 确认非本人操作 | 立即通知 |
| 3 | 仓库所有者 | 涉及多个租户或平台账号 | 立即通知 |

## 8. 事后

- 确认的泄露按安全事件复盘。

## 9. 相关链接

- 服务设计文档：[product 设计](../../../design/product.md) §6.6、§14
- 关联告警：[IotProductSignatureFailureSpike](iot-product-signature-failure-spike.md)
- 告警规则文件：`deploy/observability/prometheus/rules/product.rules.yaml`
