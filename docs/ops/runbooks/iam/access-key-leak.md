# 运维手册：SK 泄露处置

| 项目 | 内容 |
|---|---|
| 适用场景 | 应用的 SK（Secret Access Key）泄露或疑似泄露：出现在代码仓库、日志、工单、聊天记录中，或发现异常的 AK/SK 调用 |
| 所属服务 | `services/iam`（`AppService`）；apigw 校验签名并缓存解析结果 |
| 执行人 | 租户的应用管理员（权限 `iam:accessKey:delete`、`iam:app:disable`）；租户无法及时处置时由平台管理员代租户执行；安全值班跟进 |
| 所需权限 | 租户控制台或 API 的应用管理权限 |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 处置流程

```mermaid
flowchart TD
  A["发现 SK 泄露"] --> B["由 AK 字符串定位租户与应用"]
  B --> C{"只泄露了一把密钥"}
  C -->|是| D["DeleteAccessKey 吊销该密钥"]
  C -->|"否，或应用凭据整体失控"| E["DisableApp 禁用应用"]
  D --> F["等待 apigw 缓存失效（≤ 60 秒）"]
  E --> F
  F --> G["为业务方签发新密钥"]
  G --> H["复核泄露期间该应用的操作"]
```

## 2. 步骤

1. **定位**：AK 字符串格式为 `ak1-{租户 ID 紧凑形式}-{26 位随机}`，第二段是租户 ID（32 位十六进制）。由该租户的应用管理员在应用列表中找到 `access_key_id` 等于该 AK 的密钥（`ListAccessKeys` 返回的 `name` 为 `apps/{app}/accessKeys/{access_key}`，其中 `{access_key}` 是 UUID，不是 AK 字符串）。
2. **吊销**（立即执行，不要等业务方准备好新密钥）：
   - 只泄露一把：`AppService.DeleteAccessKey`（`DELETE /api/v1/apps/{app}/accessKeys/{access_key}`）。密钥在 iam 中立即失效，并发布 `app.changed`（`ACCESS_KEY_DELETED`）。
   - 凭据整体失控或无法确定泄露范围：`AppService.DisableApp`（`POST /api/v1/apps/{app}:disable`），该应用的全部密钥立即不可用。
   - 不要用 `RotateAccessKey` 带宽限期处置泄露：宽限期内旧密钥仍然有效。确需轮换时 `grace_period` 设为 0。
3. **等待 apigw 缓存失效**：apigw 缓存 AK 解析结果，收到 `app.changed` 后清除；事件未送达时缓存最长 60 秒后过期。因此吊销后最长 60 秒内泄露的 SK 仍可能通过 apigw 校验。若 [IotIamOutboxLagHigh](iot-iam-outbox-lag-high.md) 同时告警，事件可能延迟，以 60 秒缓存上限为准。
4. **签发新密钥**：`CreateAccessKey`（`POST /api/v1/apps/{app}/accessKeys`，SK 只在响应中出现一次）。每个应用最多 2 个有效密钥；已禁用的应用需先修复再 `EnableApp`。把新 SK 经安全渠道交给业务方，不要经泄露发生的渠道传递。
5. **复核泄露期间的操作**：租户审计管理员调用 `AuditService.ListAuditLogs`，按 `actor_id`（应用的 UUID，不是 AK）与泄露时间窗口过滤（单次查询窗口不超过 31 天，可分段）；同时检查 apigw 侧该 AK 的访问日志。发现越权或异常写操作时按安全事件处理。
6. **清理泄露源**：从仓库历史、日志、工单中删除 SK；仓库泄露同时按 gitleaks 流程处理。

## 3. 相关风险

- **KMS 不可用时的响应差异**：`ResolveAccessKey` 在 KMS 不可用、DEK 未缓存时，对有效 AK 返回 `UNAVAILABLE`（SK 解密失败），对不存在、已过期或应用已禁用的 AK 返回 `ACCESS_KEY_NOT_FOUND`。apigw 若把两者分别映射为 5xx 与 401，外部可以在 KMS 故障期间借响应差异判断某个 AK 是否有效。吊销后的 AK 属于后者，不会因此暴露。KMS 故障时按 [IotIamInternalAvailabilityBudgetBurn](iot-iam-internal-availability-budget-burn.md) 处置并留意 AK 探测。
- **SK 以明文交给 apigw**：`ResolveAccessKey` 经 mTLS 把 SK 明文交给 apigw（已知风险，设计 §14），只有 apigw 可以调用；其他服务的调用会触发 [IotIamAccessKeyResolveDenied](iot-iam-access-key-resolve-denied.md)。
- **角色数据范围变化不发布 `app.changed`**：AK 主体的数据范围最长滞后 60 秒，与 SK 泄露处置无关，但复核操作时注意这一时间差。

## 4. 记录

- 在安全事件记录中写明：AK（可记录 AK 字符串，不得记录 SK）、租户、应用、发现时间、吊销时间、吊销方式、新密钥签发时间、复核结论。

## 5. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §6.4（AK/SK 请求）、§14（已知缺口）
- 相关告警：[IotIamAccessKeyResolveDenied](iot-iam-access-key-resolve-denied.md)
- [安全策略](../../../../SECURITY.md)
