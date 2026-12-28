# N1 九渠道离线证据核对

按[阶段验收 §11、§16](../../../docs/design/p3-acceptance.md#11-n1-真实渠道收件)和[渠道协议](../../../docs/design/notify.md)核对一轮受控收件。`n1check` 只读本地脱敏材料并向标准输出写报告。它没有发送、重试、查询厂商、读取认证材料或改写服务状态的功能。**本目录的自动化测试全部使用合成数据。实际 N1 仍需独立授权和受控终端。**

## 使用步骤

1. 演练负责人先取得测试用途授权、联系人同意和持有证明，核对审批与最近编辑者分离、模板及签名、路由、测试时段、来源、次数与成本。测试群仅允许已同意的受控成员。单渠道单目标逐一执行，禁用合并、转发与自动补发。阿里云短信和腾讯云短信须各自独立建请求。
2. 在首次发送前封存 `n1-plan.json`，设为 0400。由独立保管人记录 `sha256sum n1-plan.json` 的 64 位十六进制摘要、封存时间与审批凭据。核对时从这份事前记录取得摘要。**禁止用事后对当前文件重新计算的值替代封存记录。**
3. 采集方从正式路径的源意图、请求、物理发送、尝试及查证记录整理 `n1-ledger.json`。观察者独立记录每一次实际收件到 `n1-terminal.jsonl`，包含重复和错误件。采集时不向观察者下发预期摘要或预填结果。两份材料分别留存来源证明，持续观察到全轮最后一次发送后至少 24 小时。
4. 发现错收、异常外发、误接真实用户、接近费用上限、缺件超期或回证冲突时，立即停止新增外发，封存证据并按[阶段验收 §15](../../../docs/design/p3-acceptance.md)关闭相应路径。复核后撤销隔离凭据。保留失败轮次和修复关联，复测另开运行号。
5. 将三份材料的受限快照放在同一个 0700 目录中，账本与终端文件权限 0600 或 0400。保持目录和材料静止。核对程序拒绝文件链接、非普通文件和大于 1 MiB 的单文件。将 `IOT_N1_DIR` 设为该目录的绝对路径，`IOT_N1_PLAN_SHA256` 设为事前保管的摘要。不要在环境变量或文件中放入厂商凭据。

在仓库根目录构建。保留二进制的退出码以区分未验、失败和无效。

```sh
mkdir -p tmp
(cd test && go build -o ../tmp/n1check ./interop/notify)
```

运行以下命令会将两份报告写入同一受限目录，禁止覆盖已有报告。工具本身不打开任何输出文件。

```sh
(
  set -euC
  umask 077
  export IOT_TEST_SUITE=interop
  score=0
  rows=0
  ./tmp/n1check -dir "$IOT_N1_DIR" -plan-sha256 "$IOT_N1_PLAN_SHA256" \
    > "$IOT_N1_DIR/p3-score.json" || score=$?
  ./tmp/n1check -dir "$IOT_N1_DIR" -plan-sha256 "$IOT_N1_PLAN_SHA256" -receipts \
    > "$IOT_N1_DIR/p3-receipts.jsonl" || rows=$?
  test "$score" = "$rows" || exit 4
  exit "$score"
)
```

受控联调也可按 TEST-46、47 显式运行单目录用例。先导出同一组 `IOT_N1_DIR`、`IOT_N1_PLAN_SHA256`。只在允许接触脱敏报告的终端运行，关闭测试结果缓存。

```sh
cd test
IOT_TEST_SUITE=interop go test -tags e2e -count=1 -run '^TestN1$' ./interop/notify
```

没有选择 `interop` 时联调用例跳过。选入后材料缺失或任一渠道未通过均会使测试失败。日常回归跑 `cd test && go test -race ./internal/notifycheck ./interop/notify`，无需环境变量和任何收件账户。

## 材料约定

所有文件均使用 UTF-8 JSON。字段名大小写敏感，拒绝额外字段、重复键、多个顶层值和 JSONL 空白行。每份账本最多 512 次尝试，每份终端文件最多 512 行。材料超界时保留原始脱敏快照并登记异常，禁止裁剪成通过样本。字段类型以[材料定义](../../internal/notifycheck/evidence.go)、[终端证据](../../internal/notifycheck/terminal.go)和[回证证据](../../internal/notifycheck/provider.go)为准。

- 别名为 1～65535 的小整数。同一实体类型在本轮内使用一一映射，例如相同目标在三类材料中始终使用同一别名。不同原始流水使用不同别名，即使来自不同厂商。映射表留在受限采集端，禁止提供给核对工具。
- 时间 `*_ms` 为 UTC Unix 毫秒整数。修订号和金额为非负整数，修订号必须大于零。金额按同一渠道预先约定的最小计价单位登记。免费路径的预算和实际金额均填 0。
- 摘要使用小写 64 位十六进制 SHA-256。采集端对批准编号槽内的完整一次性标记按原始 UTF-8 字节计算摘要，禁止裁切、去空白、大小写转换或对整条消息取代标记做摘要。标记须不可预测、符合模板限制，不得用于认证。Webhook 原始请求摘要单独计算。
- 禁止填入明文标记、正文、电话号码、地址、用户标识、原始流水、录音、真实群名、令牌、密钥、签名值或任何可重用认证材料。协议验证和人工核查在各自受控端完成，核对工具只比较脱敏字段及其核验结论。材料真实性、授权有效性和观察者独立性由保管人与审核人员负责。

### 事前清单

`n1-plan.json` 是单个对象。根字段为 `version=1`、`run` 运行别名、`commit` 完整小写 Git 提交号、`config_sha256` 配置摘要、`sealed_ms` 封存时间及 `channels` 数组。每个渠道最多一项。未获准或缺少必要前提时可不列该渠道，结果保持未验。列入的每一项使用下表字段。

| 字段 | 约定 |
|---|---|
| `channel` | 下文矩阵中的固定枚举 |
| `route` | 对象含 `account` 账号、应用或机器人别名，`region` 区域别名，`revision` 路由修订和 `content` 对象 |
| `route.content` | `target` 目标别名、`template` 模板别名、`revision` 模板修订、`language` 语言别名 |
| `observer`、`approver`、`editor` | 观察者、审批员、最近编辑者别名。审批员和最近编辑者必须不同。三类机器人各自使用独立群和观察账号 |
| `start_ms`、`end_ms` | 批准窗口左闭右开。起点晚于封存时间，计划、源提交和发送均须在窗口内 |
| `max_cost`、`max_sends` | 费用与次数上限，次数预算至少 3。即使预算充足也只接受恰好三笔独立发送 |
| `authorized`、`consent`、`ownership` | 测试用途授权、联系人同意、地址持有证明 |
| `template_signed`、`source_allowed` | 模板与签名审核、来源许可 |
| `terminal_ready`、`isolated_credentials`、`controlled_members` | 指定终端可用、可用凭据已按渠道隔离、成员均已同意且受控 |
| `single_target`、`no_merge_forward_retry`、`random_markers` | 单目标、已禁用合并转发补发、标记不可预测且仅在批准编号槽使用 |
| `marks` | 三个对象，每个含 `marker_sha256`、`source`、`planned_ms`。来源 `RULE` 和 `ALARM` 各至少一次。全轮 27 个摘要均须不同 |

以上核验布尔字段均须为 `true` 才能发送。无适用操作的渠道也须由责任人核实对应风险已排除。可运行的未授权空清单示意仅供验证拒绝路径。

```json
{
  "version": 1,
  "run": 1,
  "commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "config_sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
  "sealed_ms": 1,
  "channels": []
}
```

### 发送与查证账本

`n1-ledger.json` 是单个对象。根字段含 `version=1`、`run`、`plan_sha256` 封存摘要、`reviewer` 复核人别名、`from_ms` 和 `through_ms` 连续观察首末时刻、`clock_error_ms` 跨时钟偏差上界、`continuous` 是否连续、`channels` 闭环数组和 `attempts` 尝试数组。时钟在开始、结束及每分钟核对，偏差上界不得大于 10 ms。同一时钟可填 0。零尝试时允许空数组，独立终端文件保持零字节。

每条闭环包含 `channel`、`cost` 实际费用、`billing_matched` 全量账单相符、`safety_cleared` 安全复核通过且未触发任何中止条件、`credentials_revoked` 已复核并撤销凭据。异常计费和达到正数费用上限均失败。发现风险时将 `safety_cleared` 记为 `false`，无需等待 24 小时。

| 每条 `attempts` 的字段 | 约定 |
|---|---|
| `channel`、`marker_sha256`、`source`、`route` | 发送侧实际值，结构与清单同名字段一致 |
| `intent`、`request`、`dispatch`、`attempt` | 源意图、通知请求、物理发送、尝试的别名。各类键全轮唯一。站内信以对应入库操作关联 |
| `committed_ms`、`sent_ms`、`accepted_ms` | 源动作持久提交、首次实际发送、渠道受理或持久提交确认的时刻。每次额外尝试单独登记 |
| `production_path`、`recipients` | 正式触发路径为 `true`，实际目标数为 1。探测、模拟和批量发送均不合格 |
| `evidence` | 下方矩阵的服务事实枚举，邮件与机器人保持实际受理等级 |
| `provider_ref`、`out_id` | 短信或语音的厂商流水别名。阿里云短信还须登记短关联码别名。其他路径不适用的字段省略 |
| `webhook` | 仅签收型 Webhook 使用，含 `request_sha256`、`receipt` 签收编号别名、`committed_ms`、`signature_verified`。最后一项表示发送方按独立响应密钥完成二次验签 |
| `reports` | 短信与语音每次尝试均须提供匹配的终局回证。其他渠道省略或空数组 |

每条 `reports` 包含 `attempt`、`provider_ref`、`account`、`target`、`matched_ms` 查证匹配时刻和 `proof` 对象。按原尝试、账号或应用、目的与流水精确关联。采集端按同一事实去重，保留所有冲突。禁止用最新一条代替。终局回证的 `proof` 如下。

| 渠道 | 必需字段 |
|---|---|
| `ALI_SMS` | 流水对应 BizId。`send_day` 为东八区发送日字符串 `YYYYMMDD`，`out_id` 和 `template` 为原短关联码及模板别名。`send_status=3`、`err_code="DELIVERED"` |
| `TENCENT_SMS` | 应用和 SerialNo 必须对应原尝试。`window_from_ms` 为发送时刻向下取整秒后减 300 秒，`window_to_ms` 覆盖发送且不晚于查证时刻。`offset=0`、`limit=100`、`complete=true` 表示满页已按秒二分且无截断，`report_status="SUCCESS"` |
| `ALI_VOICE` | 流水对应 CallId。`query_day` 使用东八区发起日字符串，通知产品 `prod_id="11000000300006"`，`call_ms` 与发送时刻相差至多 5 分钟，`duration` 为正整数秒，`state=200000` |

阿里云两类日期查询在午夜前后 5 分钟内允许相邻候选日。每次厂商成功匹配须在各自首次发送后 24 小时内完成，禁止按全轮最后一次发送重新起算。

### 独立终端记录

`n1-terminal.jsonl` 每行记录一次实际出现，字段为 `run`、`channel`、`marker_sha256`、`content`、`observer`、`observed_ms`、`independent` 和 `proof`。其中 `content` 与清单 `route.content` 同结构，按实际出现的目标、模板修订与语言填写。`observer` 为实际核验账号别名，`independent=true` 表示观察者独立记录。`observed_ms` 使用终端出现时刻。未出现时不补行。下表中所有肯定核验字段均须为 `true`。

| 渠道 | 发送侧 `evidence` | 独立终端 `proof` |
|---|---|---|
| `INBOX` | `DELIVERED/INBOX_COMMIT` | `dispatch` 匹配，`committed_rows=1`，本人可读取 `owner_get`、`unread_before`、`read_after`、`mark_idempotent` 和另一用户不可见 `other_hidden` |
| `WEBHOOK` | `DELIVERED/WEBHOOK_COMMITTED` | `message_id` 对应 `dispatch`。`request_sha256`、`receipt`、`committed_ms` 与发送账本一致，提交时刻等于终端出现时刻。`persisted` 与 `independent_response_key` 证明接收端已提交并使用独立响应密钥 |
| `SMTP` | `ACCEPTED/RELAY_ACCEPTED` | `message_id` 对应物理发送标识，`mailbox_read`、`spam_checked`。含垃圾箱的重复件也逐行登记 |
| `ALI_SMS` | `ACCEPTED/SMS_ACCEPTED` | `terminal_read`，在指定终端实际读取 |
| `TENCENT_SMS` | `ACCEPTED/SMS_ACCEPTED` | `terminal_read`，在指定终端实际读取 |
| `ALI_VOICE` | `ACCEPTED/VOICE_ACCEPTED` | `answered`、`full_recitation`，本人接听并独立复述完整标记 |
| `DINGTALK` | `ACCEPTED/BOT_ACCEPTED` | `sender` 对应机器人账号，`read_only`、`full_marker` |
| `FEISHU` | `ACCEPTED/BOT_ACCEPTED` | `sender`、`read_only`、`full_marker`，另核对独立群、账号与语言 |
| `WECOM` | `ACCEPTED/BOT_ACCEPTED` | `sender`、`read_only`、`full_marker`、`no_extra_mentions` |

## 判定与归档

| 退出码 | 结果 | 处理 |
|---|---|---|
| 0 | `pass` | 9 个渠道各 3/3，源提交后 10 分钟内恰好收件一次，需回证的路径均匹配，24 小时观察和安全闭环完整 |
| 1 | `fail` | 已发生违规、已发送后缺件超期、重复、错收、串单、冲突或其他明确失败。立即暂停对应路径 |
| 2 | `unverified` | 缺少已批准的渠道、未取得终端或凭据且未发送、仍在观察窗口内或尚未完成凭据撤销 |
| 4 | `invalid` | 清单、格式、权限、时间或采集连续性无效。参数错误及输出失败也返回 4，此时可能没有完整报告 |

时间上限含等号。有时钟误差且无法确定是否越界时记为无效。截止时没有终端或厂商事实按缺件处理。已证实的违规优先于其他未验项。任何非零退出码均阻止整轮通过。

以 `p3-score.json` 的顶层 `result` 和进程退出码作整轮结论。`channels` 按渠道列计划、尝试、收件、重复、匹配和问题。`rows` 与 `p3-receipts.jsonl` 按计划标记列出各阶段时刻、关联别名、预期与实得差异和厂商结论。`matched` 仅统计逐条核对结果，不能替代整轮观察、安全闭环和跨渠道唯一性判定。意外标记只记差异数量，不回显未批准的内容。

在受限的 `p3-manifest.json` 另记实际命令、镜像、部署与时钟证据、审核角色、保留位置和复测关联。对照评分中的判定器版本、运行别名、源码提交、配置摘要和三个输入文件摘要。只归档获准的脱敏报告，按保留规则清理临时副本。
