# 保留存量租户限额

适用于从统一部署上限升级到按套餐限额的环境。平台运维在 [P4 升级第 3 步](../../../design/p4-operations.md)完成 IAM 迁移和所有副本升级后执行，核对完成再升级 connector。全新环境跳过本步骤。

## 1. 核对原有上限

1. 记录切换时刻，使用带时区的 RFC 3339 时间。只有在该时刻之前创建、状态为 `active` 或 `disabled` 的普通租户参与。平台租户和已进入注销流程的租户跳过。
2. 查看升级前的部署配置，按下表确认需要保留的上限。命令使用 IAM 运行时配置和常规数据库账号，不读取其他服务的配置，也不需要平台数据库账号。

   | 键 | 缺省旧上限 |
   |---|---:|
   | `devices_per_tenant` | 100000 |
   | `products_per_tenant` | 1000 |
   | `tsl_bytes_per_tenant` | 1073741824 字节 |
   | `apps_per_tenant` | 1000 |
   | `users_per_tenant`、`rules_per_tenant`、`subscriptions_per_tenant`、`queued_commands_per_tenant`、`online_connections_per_tenant`、`uplink_messages_per_day` | 各自取当前 `enterprise` 套餐值 |

3. 部署上限有改动时用 `--set 键=整数` 指定，取值为 1 到 10¹⁵。同一键只能出现一次。新增能力沿用套餐，不允许用此命令调整。

## 2. 预演、写入与复查

1. 设置本次升级实际使用的切换时刻和参数。下面示例使用 Bash，演示旧部署设备上限为 120000 的情况。旧部署使用默认值时去掉 `--set`。

   ```bash
   cutover_utc=2026-12-31T00:00:00Z
   args=(quota preserve -c /etc/iot/iam.yaml --before "$cutover_utc" --set devices_per_tenant=120000)
   iam "${args[@]}" --dry-run
   ```

2. 对照租户清单核对并签认差异，保存切换时间、参数和输出。预演按租户读取只读快照。正式执行在锁内重新核对套餐与覆盖值，保留管理员同时写入的覆盖。若两次结果不同，依据该租户审计复核。

   | 输出字段 | 处理 |
   |---|---|
   | `tenant_id`、`would_add` | 该租户套餐低于旧上限且尚未覆盖的键，按字母排序 |
   | `tenant_id`、`added` | 正式执行时该租户已提交的键 |
   | `tenant_id`、`over`、`used`、`limit` | 即使补齐上限，用户或应用仍超额。停用的资源也计数。由平台管理员决定是否调整，命令不会删除资源 |

3. 签认后使用相同参数写入。确认退出码为 0，再次预演，核对没有 `would_add`。对仍超额的租户保留处置记录。无差异且无超额时命令不输出内容。

   ```bash
   iam "${args[@]}" && iam "${args[@]}" --dry-run
   ```

4. 通过 `TenantService.GetTenant` 核对 `quota_overrides` 和 `quotas`。有变化的租户各产生一条 `audit.iam.tenant.updated` 审计与一条 `dom.iam.tenant.updated` 事件，操作者为 `system:iam-cli`，由运行中的 IAM 从 outbox 发布。其余资源在用量采样启用后用 `ListTenantUsage` 核对。

## 3. 中断、恢复与回退

1. 遇到非零退出时暂停后续升级。检查报错中的租户 ID 和原因。每个租户独立提交，先前完成的变更仍生效。提交结果未知或输出失败时先重新预演，再用原参数重跑，已有覆盖不会重复写入。
2. 事件未到达时依次检查 [outbox 积压](iot-iam-outbox-lag-high.md)、[outbox 隔离](iot-iam-outbox-quarantined.md)和[审计消费积压](iot-iam-audit-consumer-lag-high.md)。数据与审计不一致时交 IAM 负责人核查，暂停放行。
3. 上限设置错误时，由有 `iam:tenant:update` 权限的平台租户用户获取最新租户及 etag，保留其他键，用 `UpdateTenant` 整体替换 `quota_overrides`。仅重跑命令不能改写已有覆盖。应用回退先退配额执行方，最后退 IAM，保留新增列与数据，见[配额发布与回滚](../../../design/p4-quota.md#20-发布与回滚)。
