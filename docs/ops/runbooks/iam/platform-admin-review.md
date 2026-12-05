# 运维手册：padm 操作每周复核

| 项目 | 内容 |
|---|---|
| 适用场景 | 每周复核平台人员（平台超级管理员 `padm`、平台运营）的登录与全部变更操作，包括代租户操作 |
| 所属服务 | `services/iam`（`AuditService`，经 `services/apigw` 的北向 REST 访问） |
| 执行人 | 平台审计管理员（平台租户内持有内置角色 `platform_auditor` 的用户；不得由被复核的管理员本人执行） |
| 所需权限 | `iam:auditLog:read`、`iam:loginLog:read`（平台租户） |
| 频率 | 每周一次，覆盖上一个自然周；发现异常时立即升级 |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 背景

P4 之前平台管理员只凭口令登录（SEC-43 偏差），每周复核是补偿控制之一（设计 §14）。平台人员的跨租户操作写两份审计：被操作租户中的原记录，以及平台租户中的副本。副本的 `tenant` 为被操作租户、`actor_tenant` 为平台租户、`source_audit_log` 指向原记录（库内对应 `origin_tenant_id` 与 `actor_tenant_id`）。因此平台审计管理员只在平台租户内查询，就能看到平台人员在所有租户中的操作。

| 记录 | 位置 | 过滤方式 |
|---|---|---|
| 平台人员在平台租户内的操作（平台用户、平台安全策略等） | 平台租户原记录（`origin_tenant_id` 为空） | `tenant = "tenants/<平台租户 ID>"` |
| 平台人员对某个租户的操作（代租户、平台运营管理该租户） | 平台租户中的副本（`origin_tenant_id` = 被操作租户） | `tenant = "tenants/<被操作租户 ID>"` |
| 两者合计 | 平台租户全部记录 | 只给时间窗口 |

`AuditService` 不提供按 `actor_tenant` 过滤；平台租户中所有记录的操作者都属于平台租户或为系统主体，按 `actor_id` 过滤具体的管理员，并查看输出中的 `actor_tenant` 与 `actor_type`。

## 2. 步骤

```mermaid
flowchart TD
  A["每周复核开始"] --> B["拉取上周平台租户登录日志"]
  B --> C["拉取上周平台租户全部审计"]
  C --> D["逐条对照变更工单与告警确认记录"]
  D --> E{"是否有无法解释的操作"}
  E -->|否| F["签署复核记录"]
  E -->|是| G["升级安全值班<br/>按安全事件处置"]
```

查询经 apigw 调用 `AuditService` 的 REST 接口（`ListLoginLogs`、`ListAuditLogs`、`GetAuditLog`），以平台审计管理员的身份登录平台租户（租户编码 `platform`）；查询窗口为 `[下界, 上界)`，跨度不超过 31 天；结果按发生时间倒序，用 `page_token` 翻页（不支持 skip）。`filter` 含空格与引号，用 `curl -G --data-urlencode` 编码。下例以本地全栈（apigw 宿主端口 18082）为准，生产替换为 apigw 的入口地址。

平台租户的验证码策略固定为 `ALWAYS`：每次登录都要先取验证码并读出图中的字符；每个验证码只能用一次、2 分钟内有效，登录失败同样会用掉它。`TOKEN` 为空时按输出的 `reason` 处理（`CAPTCHA_INVALID`：验证码读错或过期；`LOGIN_FAILED`：登录名或口令错误；`LOGIN_IP_DENIED`：不在平台租户登录 IP 白名单内的网络位置），然后从取验证码开始重新登录。新建的审计管理员首次登录须改密，流程见[首次引导](first-bootstrap.md)第 3 节第 6 步。

```bash
GW=http://127.0.0.1:18082
# 平台租户的验证码策略固定为 ALWAYS：每次登录先取验证码，每个验证码只能用一次（2 分钟有效）
curl -s -X POST "$GW/api/v1/auth:generateCaptcha" -H 'Content-Type: application/json' -d '{}' > captcha.json
CAPTCHA_ID=$(jq -r .captchaId captcha.json)
jq -r .image captcha.json | base64 -d > captcha.png   # 查看图片，读出验证码
curl -s -X POST "$GW/api/v1/auth:login" -H 'Content-Type: application/json' \
  -d "{\"tenant\":\"platform\",\"username\":\"<审计管理员登录名>\",\"password\":\"<口令>\",\"captchaId\":\"$CAPTCHA_ID\",\"captchaAnswer\":\"<图中验证码>\"}" \
  > login.json
TOKEN=$(jq -r '.tokens.accessToken // empty' login.json)
[ -n "$TOKEN" ] || jq -r '"登录失败：" + .reason + " " + .message' login.json
rm -f captcha.json captcha.png login.json
FROM=2026-11-23T00:00:00Z TO=2026-11-30T00:00:00Z
```

1. **登录记录**：

   ```bash
   curl -s -G "$GW/api/v1/loginLogs" -H "Authorization: Bearer $TOKEN" \
     --data-urlencode "filter=occur_time >= \"$FROM\" AND occur_time < \"$TO\" AND event = \"LOGIN\" AND result = \"SUCCEEDED\"" \
     --data-urlencode 'page_size=500'
   # 下一页：追加 --data-urlencode "page_token=<上一页的 nextPageToken>"，filter 与 page_size 保持不变
   ```

   逐条对照当周 [IotIamPlatformAdminLogin](iot-iam-platform-admin-login.md) 告警的确认结论：每次超级管理员登录都要有对应的运维计划或工单。再把 `result = "FAILED"` 的记录按 `username`、`client_ip`、`failure_reason` 汇总，对照 [IotIamPlatformLoginFailures](iot-iam-platform-login-failures.md)；`attempted_tenant_code` 非空的记录是对不存在租户编码的探测。
2. **全部变更**：

   ```bash
   curl -s -G "$GW/api/v1/auditLogs" -H "Authorization: Bearer $TOKEN" \
     --data-urlencode "filter=occur_time >= \"$FROM\" AND occur_time < \"$TO\"" \
     --data-urlencode 'page_size=500'
   ```

   重点检查：

   | 检查项 | 识别方式 |
   |---|---|
   | 代租户操作有无工单 | `tenant` 不是平台租户的记录（副本），按 `tenant` 分组逐条对照工单 |
   | 代租户读操作（后端不审计、由 apigw 审计，ADR-0032） | `source = "apigw"`、`action = "access"`，`method` 为被调用的 RPC，`resource_type` 为路由模板；同样对照工单 |
   | 平台租户安全策略变更（白名单、锁定、会话） | `resource_type = "iam.iot/SecurityPolicy"` |
   | 平台用户与角色变更 | `resource_type` 为 `iam.iot/User`、`iam.iot/Role`，特别是授予平台角色 |
   | 租户的创建、停用、启用 | `resource_type = "iam.iot/Tenant"` |
   | break-glass 解锁、强制下线 | 用户的解锁与会话吊销记录，对照 [break-glass 解锁](break-glass-unlock.md) 的值班记录 |
   | DEK 维护 | `resource_type = "iam.iot/TenantDataKey"`、`action = "rewrapped"`，对照密钥轮换工单 |
   | 失败的操作 | `result = "FAILED"`，关注重复的越权尝试 |

3. **单个租户或单个管理员**：需要深入时在 `filter` 中追加条件，例如 `tenant = "tenants/<租户 ID>"` 或 `actor_id = "<管理员用户 ID>"`；用 `GetAuditLog`（`GET /api/v1/auditLogs/<ID>`）按 `source_audit_log` 查看被操作租户中的原记录。
4. **核对直连数据库的变更**：[平台租户白名单恢复](platform-allowlist-recovery.md) 等直连数据库的操作不产生审计，按变更工单逐条核对，并用 `GetSecurityPolicy` 确认当前值。
5. **签署记录**：写明复核周期、复核人、记录条数、发现的异常与处置；复核记录保留不少于审计保留期。

## 3. 发现异常时

- 无法解释的登录或操作：立即通知安全值班；按 [IotIamPlatformAdminLogin](iot-iam-platform-admin-login.md) 第 6 节吊销会话、重置口令，复核该管理员在所有租户中的操作。
- 审计缺失（例如有工单但查不到对应记录）：检查 [IotIamAuditDLQ](iot-iam-audit-dlq.md) 与 [IotIamOutboxQuarantined](iot-iam-outbox-quarantined.md) 是否有未处置的消息。

## 4. 已知限制

- `ListLoginLogs` 不支持按 `attempted_tenant_code` 过滤，探测记录需要逐页查看。
- 审计只追加，但表 owner 与 DBA 仍能修改，P1 没有篡改检测（设计 §14 已知缺口，P4 引入哈希链）；复核依赖审计本身未被篡改。

## 5. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §6.7（审计落库与跨租户副本）、§14（补偿控制、已知缺口）
- `api/proto/iot/iam/v1/audit_service.proto`（过滤字段与时间窗口规则）
