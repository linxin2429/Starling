# Runbook：IotProductSignatureFailureSpike

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProductSignatureFailureSpike`（与 `deploy/observability/prometheus/rules/product.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/product`（部署单元：product，`InternalService.VerifyProductSignature`） |
| 严重级别 | warning |
| 负责人 | product 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 产品与物模型 product」（UID `iot-product`）「动态注册签名校验」 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-07 随 0055 编写） |

## 1. 告警定义

```yaml
- alert: IotProductSignatureFailureSpike
  expr: |
    (
      sum(increase(iot_product_signature_verifications_total{result="invalid"}[10m]))
        / sum(increase(iot_product_signature_verifications_total[10m]))
    ) > 0.5
    and sum(increase(iot_product_signature_verifications_total{result="invalid"}[10m])) > 100
  labels:
    severity: warning
    service: product
  annotations:
    summary: "动态注册签名校验失败激增"
    runbook_url: "docs/ops/runbooks/product/iot-product-signature-failure-spike.md"
```

## 2. 含义

- 动态注册（设备协议 §2.6）由 device 调用 `VerifyProductSignature`：product 按协议拼接待签名串，以 `productSecret` 做 HMAC-SHA256 并常量时间比较。`invalid` 包括签名错误、`productKey` 不存在、产品已删除；`disabled` 为产品未开启动态注册。
- 10 分钟内失败占比超过一半且超过 100 次，说明有大量错误签名的注册请求：可能是 `productSecret` 爆破、泄露后被抢注未激活设备（重置密钥后旧固件仍在用旧密钥也会造成同样的现象），或设备端签名实现错误。
- 盲区：指标不带租户与产品；按产品定位要看 device / connector 的注册日志与审计。注册限速（每产品 10 次/秒、每来源 IP 5 次/分钟）在调用 product 之前执行（P4）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 若密钥已泄露，攻击者可抢注未激活的设备名 | 注册成功的设备是否来自异常来源 |
| 设备 | 合法设备的注册不受影响（除非密钥刚被重置、固件未更新） | `result="valid"` 的速率 |
| 数据 | 无 | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 值班 IM；确认泄露时通知安全值班与租户 |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"是否刚重置过 productSecret"}
  B -->|是| C["旧固件仍用旧密钥：通知租户更新"]
  B -->|否| D{"失败集中在少数来源 IP"}
  D -->|是| E["按爆破处置：封禁来源、加严限速"]
  D -->|否| F{"是否有异常的注册成功"}
  F -->|是| G["按密钥泄露处置：联系租户重置密钥"]
  F -->|否| H["排查设备端签名实现"]
```

1. **结果分布**：

   ```promql
   sum by (result) (increase(iot_product_signature_verifications_total[10m]))
   sum by (op) (increase(iot_product_secret_operations_total[24h]))
   ```

2. **日志**（product 的签名校验不记录签名与密钥；来源与设备名在 device / connector 的注册日志中）：

   ```logql
   {service_name="product"} | method="/iot.product.v1.InternalService/VerifyProductSignature" | level=~"WARN|ERROR"
   ```

3. **审计**：经 apigw 查询目标产品近期的 `audit.product.product.secret_reset` 与 `secret_revealed` 记录（`AuditService`，过滤 `source = "product"`），确认是否刚重置或被人查看过密钥。

## 6. 处置

### 6.1 缓解

- 爆破：在入口（connector / Ingress）封禁来源 IP、加严注册限速。
- 泄露：联系租户经 `ResetProductSecret` 重置密钥（重置后旧签名立即失效），核对重置前注册的设备并删除可疑设备。

### 6.2 修复

- 设备端签名实现错误：按设备协议 §2.6 与向量 TV-4 修正。

### 6.3 回滚

- 不适用。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | product 服务负责人 | 无法判断原因 | 接到通知后 30 分钟内响应 |
| 3 | 安全值班 | 确认爆破或泄露 | 立即通知 |

## 8. 事后

- 泄露事件按安全事件复盘，核对租户的密钥查看与分发流程。

## 9. 相关链接

- 服务设计文档：[product 设计](../../../design/product.md) §6.4（签名校验）、§6.6（查看密钥）、§14（已知缺口）
- [设备协议](../../../protocol/device-protocol-v1.md) §2.6
- 关联告警：[IotProductSecretRevealBurst](iot-product-secret-reveal-burst.md)
- 告警规则文件：`deploy/observability/prometheus/rules/product.rules.yaml`
