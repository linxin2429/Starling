# Runbook：IotProductInternalCallsDenied

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProductInternalCallsDenied`（与 `deploy/observability/prometheus/rules/product.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/product`（部署单元：product，`InternalService` 的调用方白名单） |
| 严重级别 | warning |
| 负责人 | product 服务负责人 |
| 值班组 | 平台值班组；判断为横向移动时由值班人通知安全值班（本地开发环境不设值班） |
| 看板 | Grafana「IoT 平台 / 产品与物模型 product」（UID `iot-product`）「内部调用被拒（10 分钟）」 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-07 随 0055 编写） |

## 1. 告警定义

```yaml
- alert: IotProductInternalCallsDenied
  expr: sum by (caller, method) (increase(iot_product_internal_calls_total{result="denied"}[10m])) > 0
  labels:
    severity: warning
    service: product
  annotations:
    summary: "服务主体调用 product 内部接口被拒绝"
    description: "调用方 {{ $labels.caller }} 调用 {{ $labels.method }} 被调用方白名单拒绝，最近 10 分钟 {{ $value | humanize }} 次：新服务漏配 internal.callers，或服务被攻破后的横向移动"
    runbook_url: "docs/ops/runbooks/product/iot-product-internal-calls-denied.md"
```

## 2. 含义

- 服务主体（SERVICE）只能调用内部方法，并按 `internal.callers`（服务名 → 内部权限码）逐方法放行（D18）；`caller` 为令牌 `sub` 中登记的服务名，没有登记的服务归为 `unknown`。拒绝序列按「登记的调用方与 `unknown` × 内部方法」在启动时预置为 0，首次拒绝即可捕获。
- 默认白名单（设计 §11）：connector 只能 `ResolveProductConfig`；processor、command 加 `ResolveThingModel`；data 加 `ResolveStorageSchema`；device 为 `ResolveProductConfig` 与 `VerifyProductSignature`（签名校验只能授予 device，配置校验强制）。只有 script 可调用 `ResolveProductScript` 读取已发布脚本。
- 常见原因：新上线的下游服务或新调用的方法没有在 `internal.callers` 登记（发布顺序要求先登记，设计 §18）；某个服务被攻破后尝试调用不属于它的方法（例如非 device 服务调用 `VerifyProductSignature` 做签名预言机）。
- 本地开发环境的已知来源：`make e2e`（`test/e2e/product_test.go`）以下游服务的本地密钥验证白名单，有意发出两组被拒调用：`caller="data", method="/iot.product.v1.InternalService/VerifyProductSignature"` 与 `caller="device", method="/iot.product.v1.InternalService/ResolveStorageSchema"`。每次运行 e2e 后告警进入 firing，10 分钟窗口过后自动解除；只有这两个组合且时间与 e2e 运行吻合时无需处置，出现其他组合仍按第 5 节排查。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 漏配时该下游服务的对应功能不可用（例如 processor 无法取物模型） | 按 `caller`、`method` 的拒绝计数 |
| 设备 | 间接受影响 | — |
| 数据 | 无；被拒的调用没有返回任何产品数据 | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 值班 IM；疑似横向移动时立即通知安全值班 |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"caller 是否为已登记服务"}
  B -->|"是"| C{"该服务是否刚上线新功能"}
  C -->|是| D["补登记 internal.callers"]
  C -->|否| E["按横向移动处置"]
  B -->|"unknown"| F{"kid 是否属于新部署的服务"}
  F -->|是| G["补登记 principal_token.keys 与 internal.callers"]
  F -->|否| E
```

1. **确认调用方与方法**：

   ```promql
   sum by (caller, method) (increase(iot_product_internal_calls_total{result="denied"}[1h]))
   sum by (caller, method) (rate(iot_product_internal_calls_total{result="allowed"}[1h]))
   ```

2. **日志**（被拒的调用在边界记录 `PERMISSION_DENIED`，带主体与方法）：

   ```logql
   {service_name="product"} |= "PERMISSION_DENIED" | method=~"/iot.product.v1.InternalService/.*"
   ```

3. **核对配置**：`services/product/conf` 的 `internal.callers` 默认值与部署中的覆盖值；`configs/product.yaml` 的 `principal_token.keys`（kid 与服务名的绑定，ADR-0027）。

## 6. 处置

### 6.1 缓解

- 漏配：在 product 的配置中为该服务登记需要的内部权限码（只能是内部权限码，`product:productSecret:verify` 只能给 device），滚动重启 product。
- 疑似横向移动：通知安全值班；轮换该服务的内部令牌密钥（从 product 与 iam 的 `principal_token.keys` 中移除被攻破的 kid），隔离该服务实例。被拒的调用没有拿到数据，重点核查同一服务在其他内部接口上的放行记录。

### 6.2 修复

- 把下游服务的白名单登记纳入其发布清单（设计 §18：新增下游调用方时先在 product 登记，再上线调用方）。

### 6.3 回滚

- 由下游服务的发布引起且不能立即补登记时，回滚该下游服务。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | product 服务负责人 | 无法判断是漏配还是攻击 | 接到通知后 30 分钟内响应 |
| 3 | 安全值班 | 疑似横向移动 | 立即通知 |

## 8. 事后

- 横向移动事件按安全事件复盘；漏配事件补充发布检查项。

## 9. 相关链接

- 服务设计文档：[product 设计](../../../design/product.md) §9.2、§9.3、§11（`internal.callers`）、§14（STRIDE「S 伪装」）
- 告警规则文件：`deploy/observability/prometheus/rules/product.rules.yaml`
