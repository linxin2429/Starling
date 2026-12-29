# 指令归档跨任期故障核对与恢复

适用于 `cmdlog.data` 换主、写入超时、旧实例异常退出或重放后怀疑 `cmd_log` 不一致。以 [command 的 PG 主库](../design/command.md) 为准。[核对 SQL](command-log-check.sql) 只比较两份投影，不修改两库，不向 data 授予 command 的库权限。它验证这一批的主键、修订和状态，无法证明所有列相同、设备执行次数或旧写已经排空。

## 1. 先确定受影响范围

1. 记录新旧任期、失联时刻、分区、可疑批次和未决写。预读后尚未获许可的旧批应被写前复核拦住。已获许可的旧批在断连、超时、处理协程退出或新主任期开始后都可能继续生效。把内部重试和 DDL 补偿重试一起计入。不能核实旧批覆盖范围时，按整个受影响分区排查。分区也不明确时核对全部分区。
2. 经运维授权后停止受影响范围的写入、自动接管和人工重放，按[缓冲不足手册](runbooks/data/iot-data-events-buffer-low.md)核算 EVENTS 可用时间。保留原 durable、outbox、DLQ 和租约交接记录。核实主库时间线、迟到的设备应答及补记。对履行中的指令保留正常终结路径。
3. 在有证据表明旧实例已不能再提交新写，且每个已发出的写有存储最终结果后，才能认定旧写排空。若旧写结果未知，先做只读核对并上报存储负责人。原路径没有能覆盖全部故障的存储排空凭证。查到一次一致、关闭客户端或多等一个 TTL 都不能解除该阻断。

## 2. 导出同一窗口

由各服务授权人员分别在受控环境导出单租户、单产品、单设备的同一 UTC 创建时间窗 `[start_ms, end_ms)`，精确到毫秒。先核对租户与设备归属，禁止在共享日志或工单粘贴原消息、参数和应答。仅取下列字段，命令 ID 使用 `command.id` 和 `cmd_log.mid`，不使用事件信封 ID。

| 字段 | command PG | TDengine |
|---|---|---|
| `tenant_id`、`product_id`、`device_id` | 同名列 | 同名标签 |
| `mid` | `id` | `mid` |
| `ts_ms` | `created_at` 的 Unix 毫秒 | `ts` 的 Unix 毫秒 |
| `revision`、`state` | 同名列 | 同名列 |

PG 通过 command 既有租户只读事务导出。参数依次为租户、产品、设备、起止时刻，后两项按 UTC 时间戳绑定。

```sql
SELECT tenant_id, product_id, device_id, id AS mid,
       (extract(epoch FROM created_at) * 1000)::bigint AS ts_ms, revision, state
FROM command
WHERE tenant_id = $1 AND product_id = $2 AND device_id = $3
  AND created_at >= $4 AND created_at < $5
ORDER BY created_at DESC, id DESC LIMIT 201;
```

TDengine 先按租户的历史档位找出创建时刻可能写入的所有设备库。使用只读查询路径，逐库从 `cmd_log` 取上表七列，按相同三项归属和时间窗筛选，按 `ts DESC, mid DESC` 取至多 201 行。合并所有相关库的结果，保留重复行。两边任一侧超过 200 行时拆小窗口，遇到同一毫秒超过上限则按相同的 mid 范围再拆，确认全部范围连续覆盖。禁止截取头 200 行当作完整结果。按创建时间定位补记，不能只查故障时段新建的指令。

## 3. 执行只读比对

把两份结果分别编码成 JSON 数组，字段名见上表。UUID 使用标准或 32 位十六进制形式，时间与修订按整数无损导出，避免浮点转换。每侧至多 200 行。要求 PG 至少有一行，TDengine 成功查询且确实无记录时传 `[]`。查询失败、来源过保留期、窗口不全或只有 TDengine 有记录时，保留证据并升级处理。

在获准的隔离 PostgreSQL 中，用只读事务和参数绑定执行 [command-log-check.sql](command-log-check.sql)。`$1`～`$3` 分别为已核准的租户、产品和设备 UUID，`$4`、`$5` 为时间窗的 Unix 毫秒整数，`$6`、`$7` 为 PG 和 TDengine 的 JSON 数组。只在查询成功、结果行数与两侧 mid 并集相等、每一行都为 `match`、两侧快照稳定且窗口完整时记录本页相符。

| 结果 | 判定与动作 |
|---|---|
| `invalid` 或 SQL 出错 | 核对输入格式、归属、时间窗及条数。整页无效，重取两侧证据 |
| `unknown`、`duplicate`、`wrong_key` | 来源缺失、同一侧 mid 重复或创建时间不符。核对保留期、换档、归属和时间线，禁止直接覆盖 |
| `ahead`、`conflict` | 归档修订更大，或同修订状态不同。排查来源回退、补记和快照冲突。旧修订会被过滤，重放也不能更正同修订内容 |
| `missing`、`behind` | 核对原消息是否还在等待消费，确定最新快照和修复路径 |
| `match` | 当前投影匹配。旧写仍未排空时，匹配结果随时可能失效 |

## 4. 排空后恢复

1. 复查 command 主库。若修订又增长，重新导出。核对路由、保留期和删除边界。旧写未排空、已超过可写保留期或数据已进入清理范围时，停止修复并升级。
2. 旧写排空后确认只有一个有效写入者。仍待投递的完整快照由原链路恢复。若 DLQ 有与最新 PG 修订对应的完整事件，核对对其他读者的影响，获准后用 [ReplayDlqMessage](../design/data.md#69-死信查看重放与丢弃) 受控重放。保留原 `ce-id` 和完整快照。提交结果未知时先查审计、消息和两库现状。没有可重放原件时交由 command 与 data 负责人评审补发，不伪造死信、不改低修订、不重新发设备指令。
3. 确认消费进度后重取两库投影，记录页数、受影响条数、异常分类、授权与结果。仍有异常、未决写或范围缺失时不可宣布 G4 通过。已发现修订倒退的原场景保留失败记录，即使事后已经补齐。

## 5. 隔离演练

在 `services/data` 下运行 `go test -race -tags integration -count=1 -run '^TestDataIntegration$' ./server`。用例使用独立容器。[换主测试](../../services/data/server/leader_integration_test.go)在旧主已通过租约复核后，于驱动边界留住修订 5 的写入并返回超时。继任者写入修订 6 后，原租约无法签发新写。释放保留的批次，真实 TDengine 会按同一主键覆盖。用例检查 `match → behind`，唯一迟写结清后重放原修订 6，检查恢复为 `match` 且旧 5 重投被忽略。

[SQL 测试](../../services/data/server/cmdlog_integration_test.go)用固定的 command 权威投影和实查的 TDengine 行在 PostgreSQL 执行核对，另验缺行、额外行、跨租户、超页及同修订冲突。它不启动 command 服务。注入控制了落库顺序，未模拟真实服务端在网络断连后保留请求的具体机制，也未测量发生概率。
