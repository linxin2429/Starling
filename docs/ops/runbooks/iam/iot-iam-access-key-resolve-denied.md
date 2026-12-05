# Runbook：IotIamAccessKeyResolveDenied

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamAccessKeyResolveDenied`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/iam`（部署单元：iam，`InternalService`） |
| 严重级别 | critical |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组（由值班人通知安全值班） |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）AK 解析与内部调用面板 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

```yaml
- alert: IotIamAccessKeyResolveDenied
  expr: |
    label_replace(
      sum by (caller, method) (increase(iot_iam_internal_calls_total{result="denied"}[5m])) > 0,
      "check", "allowlist", "", ""
    )
    or label_replace(
      sum(increase(iot_iam_access_key_resolves_total{result="denied"}[5m])) > 0,
      "check", "resolver", "", ""
    )
  labels:
    severity: critical
    service: iam
  annotations:
    summary: "服务主体越权调用 iam 内部接口或解析访问密钥"
    description: "{{ if eq $labels.check \"allowlist\" }}调用方 {{ $labels.caller }} 调用 {{ $labels.method }} 被调用方白名单拒绝{{ else }}非 apigw 主体调用 ResolveAccessKey 被拒{{ end }}，最近 5 分钟 {{ $value | humanize }} 次，可能是内部令牌泄露后的横向移动"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-access-key-resolve-denied.md"
```

## 2. 含义

- 触发条件（告警标签 `check` 区分拒绝发生的位置）：
  - `check="allowlist"`：任一内部方法被不在 `internal.callers` 白名单中的服务调用（`iot_iam_internal_calls_total{result="denied"}`，`caller` 为签发内部令牌的服务名，无法识别时为 `unknown`）。
  - `check="resolver"`：`ResolveAccessKey` 的第二道校验拒绝了非 apigw 服务主体（`iot_iam_access_key_resolves_total{result="denied"}`）。
  - iam 启动时把 `internal.callers` 中每个服务与 `unknown` 调用 `InternalService` 各方法的 `denied` 计数、以及 `access_key_resolves{result="denied"}` 预先输出为 0，第一次拒绝也能被 `increase()` 捕获。
- 阈值依据：服务间调用关系在配置中固定，正常运行时不会出现拒绝。`ResolveAccessKey` 会返回 SK 明文，只有 apigw 可以调用（设计 §14 STRIDE I）；任何拒绝都可能是某个服务被攻破后在尝试横向移动，按安全事件处理。
- 常见原因：某服务被攻破，用自己的内部令牌探测 iam；新服务上线时调用关系未登记到 `internal.callers`（配置遗漏）；内部令牌 kid 策略配置错误，使调用方被识别为其他服务。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 拒绝本身没有数据泄露；若是攻击，攻击者已控制某个服务的内部令牌私钥 | `caller` 标签 |
| 设备 | 无 | — |
| 数据 | 无 | — |
| 外部系统 | 配置遗漏时，新服务调用 iam 失败 | 调用方日志 |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟内判定是否为攻击 | 值班电话 / IM，同时通知服务负责人与安全值班 |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["确认 caller 与 method"]
  B --> C{"近期是否有该调用方的发布<br/>或 internal.callers 变更"}
  C -->|"是，且调用合理"| D["配置遗漏<br/>按评审流程登记调用关系"]
  C -->|否| E["按横向移动处置<br/>通知安全值班"]
  E --> F["隔离调用方实例<br/>轮换其内部令牌密钥"]
  F --> G["排查调用方是否被攻破"]
```

1. **确认调用方与方法**：

   ```promql
   sum by (caller, method, result) (increase(iot_iam_internal_calls_total[1h]))
   sum by (result) (increase(iot_iam_access_key_resolves_total[1h]))
   ```

2. **日志与追踪**（Loki / Tempo）：

   ```logql
   {service_name="iam"} | method=~"/iot.iam.v1.InternalService/.*" | code="PermissionDenied"
   ```

   ```traceql
   { resource.service.name = "iam" && name =~ "iam.(ResolveAccessKey|ResolveRolePermissions|ExpandDepartments|ListTenantStates)" && status = error }
   ```

   从 trace 找到上游调用方的实例与请求，确认是哪个 pod / 容器发起。
3. **核对配置**：`internal.callers`（默认 apigw 可调用 `ResolveAccessKey`、`ListTenantStates`；product、device、pki 可调用 `ResolveRolePermissions`、`ExpandDepartments`；data 可调用 `ListTenantStates`）与 `principal_token.keys` 中各 kid 的 `service` / `principal_types`。

## 6. 处置

### 6.1 缓解

- 无法用发布或配置变更解释时，按横向移动处置：
  1. 通知安全值班，保留日志、trace 与调用方实例现场。
  2. 隔离调用方实例（下线或切断网络），阻止进一步探测。
  3. 从 iam 及全部校验方的 `principal_token.keys` 中移除该调用方的 kid，并为其生成新密钥（见 [密钥轮换](key-rotation.md) 的内部主体令牌一节）；各校验方滚动重启加载新配置后，该 kid 签发的内部令牌全部失效。
  4. 排查调用方是否还用透传的用户令牌访问过其他服务（设计 §14 已知缺口）。
- 配置遗漏：不要在告警处置中临时放宽白名单。按正常流程评审新的调用关系，修改 `internal.callers` 后发布。`iam:accessKey:resolve` 只能授予 apigw（配置校验拒绝其他服务）。

### 6.2 修复

- 攻击：按安全事件流程修复被攻破的服务，轮换其全部凭据。
- 配置遗漏：新建改动记录，更新 `configs/iam.yaml` 与设计 §9.2 的调用关系。

### 6.3 回滚

- 由调用方新版本引入的错误调用：回滚调用方版本。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 + 安全值班 | 告警触发 | 5 分钟内确认 |
| 2 | iam 服务负责人与调用方服务负责人 | 无法立即判定原因 | 接到通知后 15 分钟内响应 |
| 3 | 架构组 | 需要调整服务间调用关系 | 接到通知后 30 分钟内响应 |
| 4 | 仓库所有者 | 确认或疑似服务被攻破 | 立即通知；同时按安全策略处理 |

## 8. 事后

- 安全事件：完整时间线、攻击路径、轮换过的密钥清单，5 个工作日内复盘。
- 配置遗漏：在调用方的发布检查中加入「iam 调用关系已登记」。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §9.2（内部 API）、§14（STRIDE、已知缺口）
- [ADR-0027 内部主体令牌密钥](../../../adr/0027-internal-principal-token-keys.md)
- 关联运维：[SK 泄露处置](access-key-leak.md)、[密钥轮换](key-rotation.md)
- 告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
- [安全策略](../../../../SECURITY.md)
