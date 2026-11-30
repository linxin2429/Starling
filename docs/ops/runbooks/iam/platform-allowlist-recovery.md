# 运维手册：平台租户登录白名单误配恢复

| 项目 | 内容 |
|---|---|
| 适用场景 | 平台租户的登录 IP 白名单（`login_ip_allowlist`）配错，所有平台管理员登录都返回 `LOGIN_IP_DENIED`，无法再经 `UpdateSecurityPolicy` 修正 |
| 所属服务 | `services/iam`（表 `tenant_setting.security_policy`） |
| 执行人 | DBA 执行 SQL，平台运维与平台审计管理员共同确认；须有变更工单 |
| 所需权限 | 以 `iam_app` 账号连接 `iot_iam`（`NOBYPASSRLS`，在事务内设置平台租户上下文） |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 何时使用

- 先确认问题确实是白名单：登录日志（平台租户，`failure_reason = ip_denied`）或登录返回 `LOGIN_IP_DENIED`；`UNAVAILABLE` 是 Valkey 降级（[IotIamValkeyFallback](iot-iam-valkey-fallback.md)），`ACCOUNT_LOCKED` 走 [break-glass 解锁](break-glass-unlock.md)。
- 仍有平台管理员能从白名单内登录时，由他调用 `SecurityPolicyService.UpdateSecurityPolicy` 修正，不要直连数据库。
- 客户端 IP 的判定：只采信 apigw 设置的 `x-iot-client-ip`（须同时携带 apigw 的有效服务令牌），否则取连接对端地址。新白名单必须包含 iam 实际看到的那个地址。

## 2. 步骤

```mermaid
flowchart TD
  A["确认是白名单导致无法登录"] --> B["开变更工单<br/>确定新的白名单"]
  B --> C["查询平台租户 ID 与当前策略<br/>记录原值"]
  C --> D["单事务内按 revision 更新<br/>login_ip_allowlist"]
  D --> E{"更新 1 行"}
  E -->|否| F["回滚事务，重新读取后再试"]
  E -->|是| G["提交并验证平台管理员可登录"]
  G --> H["经 API 复核策略并登记"]
```

1. **确定新白名单**：只填运维跳板机或运维网段。约束与 `UpdateSecurityPolicy` 相同：每项为 CIDR 或 IP（3～43 字符），最多 100 项、不重复，**不得含前缀长度为 0 的条目**（`0.0.0.0/0`、`::/0`），生产环境不得为空。注意这条校验只拒绝 `/0`：多个宽前缀（如 `0.0.0.0/1` 加 `128.0.0.0/1`）同样覆盖全部地址，必须人工审查。写入非法值会让 iam 读取策略失败，平台租户全部登录报错。
2. **连接数据库**（本地示例；生产经 DBA 的受控通道）：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env exec postgres sh -c \
     'PGPASSWORD="$IOT_PG_APP_PASSWORD" psql -h 127.0.0.1 -U iam_app -d iot_iam'
   ```

3. **查询并记录原值**：`tenant` 是平台级表，不启用 RLS；`tenant_setting` 启用并强制 RLS，必须在事务内设置 `app.tenant_id`：

   ```sql
   SELECT id FROM tenant WHERE code = 'platform';

   BEGIN;
   SELECT set_config('app.tenant_id', '<平台租户 ID>', true);
   SELECT revision, security_policy -> 'login_ip_allowlist' AS allowlist, updated_at, updated_by
   FROM tenant_setting WHERE tenant_id = '<平台租户 ID>' FOR UPDATE;
   ```

   把查询结果（含 `revision`）贴到变更工单。
4. **在同一事务内更新**：只改 `login_ip_allowlist`，其他策略字段保持不变；`revision` 加 1（它是安全策略的 etag），带上刚读到的 `revision` 作并发保护：

   ```sql
   UPDATE tenant_setting
   SET security_policy = jsonb_set(security_policy, '{login_ip_allowlist}', '["10.10.0.0/24", "192.0.2.10/32"]'::jsonb),
       revision = revision + 1,
       updated_at = now(),
       updated_by = 'system:break-glass'
   WHERE tenant_id = '<平台租户 ID>' AND revision = <刚读到的 revision>;
   ```

   结果为 `UPDATE 1` 时执行 `COMMIT;`，否则 `ROLLBACK;` 后从第 3 步重新开始。
5. **验证**：平台管理员从新白名单内的地址登录成功（会触发 [IotIamPlatformAdminLogin](iot-iam-platform-admin-login.md)，安全值班据工单确认）。iam 每次登录都从数据库读取安全策略，修改立即生效，不需要重启。
6. **复核与登记**：登录后调用 `SecurityPolicyService.GetSecurityPolicy` 确认白名单与其他字段符合预期；需要进一步调整时用 `UpdateSecurityPolicy`（会写审计）。直连数据库的修改不产生审计与事件，必须在变更工单中记录执行人、审批人、原值、新值与时间，并纳入当周的 [padm 操作复核](platform-admin-review.md)。

## 3. 回退

- 新白名单仍不可用时，在同一流程中按第 3 步记录的原值写回（同样带 `revision` 条件）。
- 不要把白名单清空作为临时手段：生产环境平台租户的白名单为空时登录一律 `LOGIN_IP_DENIED`。

## 4. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §8.2（`tenant_setting`）、§9.3（客户端 IP 还原）、§14（补偿控制：平台租户登录 IP 白名单强制）
- 相关运维：[首次引导](first-bootstrap.md)、[break-glass 解锁](break-glass-unlock.md)
