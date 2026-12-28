# 恢复同一消息 ID 冲突的通知候选

适用范围见[通知设计 §6.2](../design/notify.md#62-从意图到结果)。`notify repair-intake` 只处理同一租户、同一 `mid` 的摘要冲突。它将未核验的隔离候选恢复为 `pending`，原 `notify-send` inbox 保留。正常工作者会再次核对来源、收件范围和路由。

**以下情形保持隔离。** 凭据仍可发布、原始字节不可得、接管时没有内部放量、授权或来源成员段无法核实、通知已过期、身份已绑定、结果不明，或仅有 `untrusted_source` 告警。已受理或已发送的通知转入[通知对账流程](runbooks/notify/README.md)。禁止重放 NOTIFY 死信、人工重建业务 ID、删除 inbox 或修改已发送记录。

## 一、隔离与取证

1. 停用涉事发布凭据，关闭相关连接并核查新权限。保留凭据标识、轮换记录、拒绝发布验证及原接管时间段的内部和外部放量清单版本。在受限工单目录生成脱敏的 `isolation.txt`，最多 64 KiB，不含口令、私钥、地址及通知正文。
2. 在 notify 库使用获准的只读会话，按租户和消息 ID 查询未处理的冲突。下面的 psql 片段使用已核实的 `tenant_id` 和 `mid` 变量。只在结果恰好一条时继续。
3. 由来源服务负责人独立核对业务意图和原始 outbox。核验人与审批人逐项核对证据，检查被隔离的候选和原意图都没有已绑定或已发送记录。

凭据撤销及原接管时放量范围由两名登记人员查证并签名确认。命令会检查证据摘要和签名，无法替代对消息总线连接和发布权限的实际核查。

```sql
BEGIN READ ONLY;
SELECT set_config('app.tenant_id', :'tenant_id', true);
SELECT q.id AS issue_id, i.mid, encode(i.request_digest, 'hex') AS candidate_digest,
       to_char(i.updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS quarantined_at
FROM notification_intake i
JOIN notify_issue q ON q.tenant_id = i.tenant_id AND q.object_id = i.mid
WHERE i.tenant_id = :'tenant_id'::uuid AND i.mid = :'mid'::uuid
  AND i.state = 'quarantined' AND i.payload_cipher IS NULL
  AND q.stage = 'intake_conflict' AND q.resolved_at IS NULL;
COMMIT;
```

来源为 `ALARM` 时核对 `alarm_notification.outbox_id` 与 `body`，来源为 `RULE` 时核对 `rule_notification.outbox_id` 和持久化的动作请求。两个来源均可在保留期内从**来源库**的原发件箱取得字节。下面的导出仅在获准的来源库只读会话执行，使用受控的 PostgreSQL 服务配置 `source_readonly`。在全新的受限目录执行，避免将正文输出到终端、日志或版本库。

```bash
set -euo pipefail
umask 077
psql -XqAt 'service=source_readonly' -v ON_ERROR_STOP=1 \
    -v tenant_id="$tenant_id" -v mid="$mid" <<'SQL' | xxd -r -p > intent.pb
BEGIN READ ONLY;
SELECT encode(payload, 'hex')
FROM mq_outbox
WHERE tenant_id = :'tenant_id'::uuid AND id = :'mid'::uuid
  AND subject = 'notify.' || replace(:'tenant_id', '-', '') || '.request'
  AND ce_type = 'iot.notify.notification.requested.v1';
COMMIT;
SQL
test -s intent.pb
sha256sum intent.pb isolation.txt
```

`intent.pb` 必须是原始的 `NotificationRequested` 二进制，最多 8192 字节。业务摘要未包含传输 `mid`，必须同时核对原字节和原消息 ID。工单绑定完整文件的 SHA-256，程序另外校验规范 protobuf、业务摘要、租户与来源，并要求原服务的 `CheckNotificationAuthorization` 返回同一个原始 `mid` 和有效授权。

## 二、登记独立核验人与审批人

在受控作业中运行与线上版本一致的 notify 二进制，使用经部署审核的 `api` 配置、服务签名身份、租户应用池和 DEK 池。作业无需连接 NATS、平台扫描库或外发网关。部署管理员控制配置、环境变量及信任根。执行人员只可提交工单文件和选择检查或应用，不能修改这些配置。

在固定路径 `/etc/iot/notify-repair/trusted.json` 挂载只读文件，权限 `0444` 或当前运行用户可读的 `0400`，上级目录也应只读。文件最多 64 KiB，未挂载时修复默认关闭。下面的占位符须替换为登记值。公钥为原始 32 字节 Ed25519 公钥的标准带填充 Base64 编码，独立保管私钥，禁止带入修复进程。用户 ID、公钥均不能重复登记。

```json
[
  {"tenant_id":"<tenant>","user_id":"<inspector>","role":"inspector","public_key":"<inspector key>"},
  {"tenant_id":"<tenant>","user_id":"<approver>","role":"approver","public_key":"<approver key>"}
]
```

两人须为同租户的不同用户，具备全量数据范围。命令每次强查 IAM，要求两人均有 `notify:notification:read`、`notify:route:publish` 和 `notify:route:use`。规则意图还需 `rule:rule:read`，告警意图还需 `alarm:alarm:read` 和 `alarm:security:read`。登记资格和 IAM 权限缺一不可。

## 三、制作并双签限时工单

将核验后的值放入同名 shell 变量，`source_service` 只能取 `RULE` 或 `ALARM`。租户、消息、隔离流水和用户均使用带连字符的小写 UUIDv7。工单使用独立 UUIDv4。所有时间使用带时区的 RFC 3339，`quarantined_at` 保留数据库微秒精度。工单自批准起最长 15 分钟，不能延长原意图期限。

下例使用 GNU date、Python 3、jq 和 OpenSSL 3。仅在凭据隔离与原内部放量都已核实时执行。外发默认禁止，只有原始外发放量证明完整且获准恢复该效果时，才可将 `original_external_allowed` 改为 `true` 并重新双签。当前外发放量仍会单独检查。

```bash
approved_at=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
expires_at=$(date -u -d "$approved_at + 10 minutes" '+%Y-%m-%dT%H:%M:%SZ')
jq -n --arg tenant_id "$tenant_id" --arg mid "$mid" --arg source "$source_service" \
  --arg issue_id "$issue_id" --arg quarantined_at "$quarantined_at" \
  --arg candidate_digest "$candidate_digest" --arg request_id "$(python3 -c 'import uuid; print(uuid.uuid4())')" \
  --arg inspector_id "$inspector_id" --arg approver_id "$approver_id" \
  --arg wire_sha256 "$(sha256sum intent.pb | cut -d' ' -f1)" \
  --arg isolation_sha256 "$(sha256sum isolation.txt | cut -d' ' -f1)" \
  --arg approved_at "$approved_at" --arg expires_at "$expires_at" \
  '$ARGS.named + {operation:"notify.repair-intake.v1",credentials_isolated:true,
    original_internal_allowed:true,original_external_allowed:false}' > approval.json
```

两人分别在各自的离线签名环境复核同一份 `approval.json`、两个文件摘要和隔离记录。每人只执行自己的签名命令。签名覆盖完整字节，包括末尾换行。任何修改都需要重新签名。

```bash
openssl pkeyutl -sign -rawin -inkey "$inspector_key" -in approval.json -out inspector.sig
openssl pkeyutl -sign -rawin -inkey "$approver_key" -in approval.json -out approver.sig
```

## 四、检查、应用和核对

作业中的五份输入都必须是普通文件。工单最多 4096 字节，每份二进制签名 64 字节。先执行检查命令，只有返回 `checked` 且本次获准提交时才单独执行第二条命令。

```bash
args=(repair-intake --approval approval.json --intent intent.pb
  --isolation-evidence isolation.txt --inspector-signature inspector.sig
  --approver-signature approver.sig)
notify --config "$notify_config" "${args[@]}"
```

```bash
notify --config "$notify_config" "${args[@]}" --apply
```

| 返回值 | 处置 |
|---|---|
| `checked` | 当前证据与授权满足条件。检查只短暂取锁，不修改业务数据。提交会重新执行核验 |
| `applied` | 候选、原待办的新代次、隔离流水的解决时间、修复凭证与审计 outbox 已在一个事务内提交。继续核对正常工作者的最终结果 |
| `already_recorded` | 相同工单已处理，停止再次执行。若发生了新的冲突，重新取证和审批 |
| 非零退出 | 失败或结果不明。先核对凭证，切勿换请求 ID 重试。授权、工单和原意图仍有效时可用完全相同的文件再次检查。过期、身份冲突和证据不符均转人工审查 |

按命令输出的 `request_id` 和原始租户在 notify 库查证。若终端丢失响应，使用双签工单里的同一个请求 ID。

```sql
BEGIN READ ONLY;
SELECT set_config('app.tenant_id', :'tenant_id', true);
SELECT request_id, issue_id, mid, inspector_id, approver_id, audit_id,
       encode(approval_sha256, 'hex') AS approval_digest, external_denied, created_at
FROM notify_intake_repair
WHERE tenant_id = :'tenant_id'::uuid AND request_id = :'request_id'::uuid;
COMMIT;
```

核对 `audit.notify.integrity.repaired` 审计事件、原隔离流水和原通知结果，确认没有生成新的业务 ID。修复进程本身不发送通知，正常工作者可能在提交后立即接管。保留脱敏证据、工单、签名及审计 ID，按受限材料处置流程清除临时原始消息。后续发现异常时停用受影响渠道并对账，禁止通过清除修复凭证或倒改数据库来撤销已发出的效果。
