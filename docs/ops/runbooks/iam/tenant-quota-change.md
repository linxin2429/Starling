# 调整租户限额与存储档位

适用于平台运营人员日常处理超额和变更套餐。升级时批量保留旧上限见[保留存量租户限额](quota-preserve.md)。平台租户自身不能换套餐、改覆盖或换档。

## 1. 核对目标与超额情况

1. 使用平台租户的用户身份，读取租户需要 `iam:tenant:read`，读取套餐需要 `iam:plan:read`，更新需要 `iam:tenant:update`。调用 `GET /api/v1/tenants/{id}`，核对租户 UUID、编码与状态。记录当前 `etag`、`plan`、`quotaOverrides`、`quotas`、`features` 和 `storageTier`。用 `GET /api/v1/plans/{code}` 对比当前与目标套餐的默认值和功能。
2. 查看受影响操作的时间、错误原因及元数据。规则和订阅新建返回 HTTP 429 且原因为 `QUOTA_EXCEEDED` 时，核对 `quota` 和 `limit`。没有套餐键时先检查请求频率或运行预算。若是 `UNAVAILABLE`，先查 IAM 可用性、调用权限与回源，调高限额无法修复这些错误。
3. 当前批次尚无 QT-8 的全平台用量采样和 QT-10 的 `ListTenantUsage`。由有该租户全部数据范围和读取权限的人员按下表核对，无法看到完整数据时标记为未知。根据 IAM 的 `quotas` 比较，数量等于限额时已无新增名额，超过时现有资源保留。降低限额前评估对新增业务的影响。

   | 键 | 当前核查方式 |
   |---|---|
   | `rules_per_tenant` | 用 `rule:rule:read` 调用 `GET /api/v1/rules`，不加过滤，按 `nextPageToken` 逐页读取，排除 `kind=KIND_MANAGED`，统计全部未删除的普通规则 |
   | `subscriptions_per_tenant` | 用 `rule:subscription:read` 调用 `GET /api/v1/ruleSubscriptions`，不加过滤，取 `totalSize`，含未启用的订阅 |
   | `devices_per_tenant` | 设备数逼近样本按 IAM 有效限额判定。创建设备的上限仍取部署配置，待 QT-4 切换。缺少有效限额时该轮不发样本 |

4. QT-8 与 QT-10 都上线后，等首轮采样完成，再由有 `data:tenantUsage:read` 权限的平台用户直接调用 `GET /api/v1/tenantUsages`。按默认租户 ID 顺序逐页核查 `asOf`、`values` 和 `quotas`，例如比较 `values.rule_count` 与 `quotas.rules_per_tenant`。按指标降序只返回前若干名。缺测不能当作零，刚变更的限额以 IAM 回读为准。

## 2. 选择修改范围

在变更单中写明目标值、原因、负责人及临时调整的到期日。调高上限不会增加平台总容量。提高连接数或日上行限额前核对[容量预算](../../../design/p4-operations.md#4-容量)。

以下示例用网关 REST 地址。`{id}` 替换为目标租户 UUID，`If-Match` 使用本次读取到的完整 `etag`（含双引号）。每次请求后重新读取，后续操作使用最新值。请求体直接填写租户字段，查询参数名为 `updateMask`。配额键保留下划线，64 位整数用十进制字符串表示。

**只在 `updateMask` 列出本次要修改的字段。** `updateMask=*` 会整体替换所有可更新字段。旧脚本未传 `storageTier` 会被拒绝，若其他必填值齐全但漏传 `quotaOverrides`，原有配额覆盖会被清空。升级前核对使用通配掩码的脚本。

### 调整覆盖值

`quotaOverrides` **整体替换**。先复制当前覆盖表，再修改需要调整的键，遗漏的键恢复套餐默认值。不要把全部有效限额 `quotas` 当作覆盖表发回。限额取值为 1 到 10¹⁵，单网关子设备上限为 1500。以下示例假定原来仅覆盖了订阅数，现要保留它并提高规则数。

```http
PATCH /api/v1/tenants/{id}?updateMask=quotaOverrides
If-Match: "7"
Content-Type: application/json

{"quotaOverrides":{"subscriptions_per_tenant":"30","rules_per_tenant":"1200"}}
```

### 换套餐并清理覆盖

单独提交 `updateMask=plan` 会保留已有覆盖与实际存储档位。改用新套餐默认限额时，在同一请求中提交新套餐和清理后的完整覆盖表。下例清空所有当前版本认识的覆盖。仍需保留的特殊限额须逐键写入。核对新套餐功能，收缩功能可能使长期授权失效，关闭 `open_api` 会影响应用访问。

```http
PATCH /api/v1/tenants/{id}?updateMask=plan,quotaOverrides
If-Match: "8"
Content-Type: application/json

{"plan":"plans/enterprise","quotaOverrides":{}}
```

### 调整存储档位

显式选择 `storageTier`，可以与套餐调整合并提交。可选档位为 `STORAGE_TIER_D30`、`STORAGE_TIER_D90`、`STORAGE_TIER_D365`、`STORAGE_TIER_D1095`。缩短保留期会递增 `grant_epoch`，长期授权需重新复核。单独调整配额不会撤权。

```http
PATCH /api/v1/tenants/{id}?updateMask=storageTier
If-Match: "9"
Content-Type: application/json

{"storageTier":"STORAGE_TIER_D365"}
```

## 3. 确认生效

1. 重新读取租户，检查套餐、覆盖表、17 个有效限额和档位。显式提交与目标套餐默认值相同的键时，IAM 省略该项覆盖。实际发生变化时核对 `audit.iam.tenant.updated` 的操作者、变更字段和前后值，检查 `dom.iam.tenant.updated` 事件。无变化的重试不会递增修订、重复记审计或发布事件。
2. 规则服务收到套餐或覆盖值广播后，下次使用时刷新缓存。正常情况下约 5 秒后核对获准的业务操作结果。若广播丢失，默认缓存最长 5 分 30 秒过期，之后仍需一次成功回源。IAM 故障时有旧值会继续使用，缺少旧值时新建返回 `UNAVAILABLE`。检查 [IAM outbox 积压](iot-iam-outbox-lag-high.md)、[隔离记录](iot-iam-outbox-quarantined.md)和调用错误，勿靠反复修改租户刷新缓存。
3. 换档时，`data-dom-tenant` 收到更新后经 10 秒防抖触发对账，另有每 10 分钟的定期对账。确认 data 的 `tenant_storage.changed` 审计和生效时间。正常对账后约 2 分钟切换，按平台接收时刻选择新库。旧数据留在原库按原期限到期。用跨越切换点的时间范围核对前后已知样本，历史查询会合并两个库。跨界的周期规则窗口可能返回 `DATA_COVERAGE_INCOMPLETE`，待窗口完全进入可信范围再核实。详见[档位路由](../../../design/data.md#611-租户档位路由)。

## 4. 冲突、回退与到期复核

- HTTP 409 时重新读取租户和最新审计，核对并发调整后重新合并，禁止用旧覆盖表直接重试。超时或连接中断时先回读确认是否已提交，若目标值和审计均已匹配，继续核对生效情况。
- 回退配置时以最新读数为基础，只恢复本次变更涉及的值。需要同时恢复套餐、覆盖和档位时用 `updateMask=plan,quotaOverrides,storageTier` 一次提交。重新换档仍有生效延迟，不迁移已写入的数据，也不能恢复已过期的数据或已失效的授权。
- 需要回退程序时按[发布与回滚](../../../design/p4-quota.md#20-发布与回滚)先退依赖限额接口的服务，最后退 IAM。保留新增列及数据。
- 临时覆盖没有自动到期机制。发起人登记到期提醒，到期按上面的步骤恢复并再次核查，每月复核剩余覆盖。
