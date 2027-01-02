# 未解决的问题

只列当前仓库中仍然存在、需要处理的问题，解决后删除。登记和删除的约定见[文档规范](standards/documentation.md)第 3.7 节，每周的复盘见 [Git 工作流](standards/git-workflow.md)第 8 节。

- 各节内按影响从大到小排列，新条目插入相应位置。
- 「来源」是登记过该问题的改动记录。编号多，说明反复遇到却一直没有处理。
- 标注「待核实」的条目缺少证据，处理前先确认。其余条目都在代码、配置或文档中核对过。
- 不含总体设计中尚未开始的阶段功能，也不含设计文档和 ADR 已接受的限制。

## 1. 缺陷

### 1.1 服务与部署

| 问题 | 来源 | 现状与下一步 |
|---|---|---|
| 缺报告警恢复后，设备只上报一条又沉默时，不再触发新的缺报告警，直到设备再次上报 | 0390 | 恢复和再次触发都以同一条上报为因果根，`services/rule/internal/data/workflow/guard.go` 的 `repeated` 把第二次当成反馈环，以 `FEEDBACK_LOOP` 抑制，状态不更新，等待也随之结束。复现：缺报规则触发后上报一条使它恢复，再等满一个宽度。起点由 `pkg/ruleengine/operators.go` 的 `missing` 写入 `FirstCause`。建议由到期触发的动作以这次唤醒为因果根，或把触发与恢复的分支计入路径，并补上述集成用例 |
| 一条合规的设备上报仍可能被规则服务整条拒绝，使这台设备的窗口重新计时。租户的规则读取八个以上文本属性，且上报的取值都接近 4 KiB 时，合计超过 32 KiB，规则服务判为永久错误并登记来源丢失 | 0383 | `pkg/ruleengine/project.go` 的 `project` 返回 `ErrBudget`，`consumer.go` 的 `classified` 归为永久错误。由代码和现有单元测试得出，尚未端到端复现。建议只让这条规则本次不成立并记录原因，不影响来源进度 |
| 结构体、数组和事件参数中的 `float`、`double` 恰好取整数值时（如 `30.0`），读取它的规则判为类型不符，不会触发。绝对值超过 2^53−1 的 `long` 在这些位置也读不到 | 0383 | 取值编码成 JSON 后只剩 `30`，`ParseFields` 按字面量得到整数，`services/rule/internal/biz/workflow/evaluate.go` 的 `typed` 只还原枚举和日期。由代码和单元测试得出，尚未端到端复现。建议在 `typed` 中按规则声明的类型还原，只限来自 JSON 的取值，并增加端到端用例。单独上报的标量属性自带类型，不受影响 |
| 停用租户后，规则服务把它的设备事件重试 5 次再转入死信，告警服务每 2 秒重试释放它的托管策略，没有终点。两者触发 `IotRuleDeadLetter` 与 `IotAlarmReleaseStalled`，需要人工处理 | 0391 | 隔离全栈的端到端用例停用测试租户后出现。规则设计要求租户停用时立即停止新处置，但规则目录返回的 `ErrDenied` 没有在 `services/rule/internal/service/workflow/consumer.go` 的 `classified` 中单独归类，按暂时错误重投。`services/alarm/internal/biz/queue.go` 的 `reschedule` 对 `release` 固定 2 秒重试，不区分拒绝与暂时故障。建议确认租户已停用时直接跳过这条事件，并结束释放任务，重新启用时再对账 |
| 设备上线瞬间入队的异步指令，若当时 scheduler 短暂不可用，可能要等周期核对（约 3～13 分钟）才写出 | 0385 | `services/command/internal/biz/queue.go` 的 `recheckSession` 登记失败时把队首键写入意图表，补登记得到 `SUPERSEDED` 后按完成处理，不会改用指令键。0385 审查时用临时用例复现。可在登记失败时改存指令键，或由登记者对队首键的 `SUPERSEDED` 换键，先补 `TimerResend` 模型 |
| scheduler 的 `ScheduleTimerIntents` 与 `timer_receipt` 表没有调用方，却增加了一套判定分支、迁移、清理清单和测试 | 0304、0385 | ADR-0076 已否决。删除接口、权限码、`services/scheduler/internal/biz/intent.go` 与回执仓储，新增迁移删表。删表须先向仓库所有者确认 |
| 接入节点被回收后，迟到的登记可以恢复没有索引的会话，使下行指向已退出的节点，直到设备下次上线。同节点重连时，迟到的旧移除还可能删掉新会话的索引 | 0297、0300、0304、0310、0382、0386 | 见[反例清单](design/counterexample-backlog.md)第 02 条。残留条目不再压掉离线事件。先统计残留条目的数量和来源，再决定是否采用 ADR-0072 的跨分片写入截止，采用前补齐不同宿主机之间的时差数据 |
| 查询隔离没有达到目标。另一租户执行大范围聚合时，单设备原始数据查询的 P99 增长 25%，要求低于 20% | 0103、0240、0243 | [data 设计](design/data.md)的 G7 标注尚未达标。0379 已将聚合名额改为每 13 台占 1 个、增加副本级重聚合通道与可见性前名额预检、单设备交互聚合改直查子表并提高查询池 `MaxIdleConns` 至 16，真实 TDengine 模拟对比已显著收窄 P99 增量，仍需在两台主机的全栈压测环境重跑 `TestDataLoad` 确认达标（低于 20%）后才能关闭（AGENTS.md §9） |
| `iam_platform` 可以修改和删除 `tenant_data_key`，代码只用它读取。该账号能绕过 RLS，泄露后可以破坏全部租户的数据密钥 | 0058 | `services/iam/internal/data/migrations/migrations.go` 授予了 `SELECT, UPDATE, DELETE`。新增迁移收回后两项，需独立审查 |
| 单副本的计划流也启用原子发布，每批都要落盘，处理器吞吐由约 1.8 万降到 4,176 条/秒，影响默认的本地环境 | 0345 | `pkg/mq/pipeline.go` 无条件设置 `AllowAtomicPublish`。只在副本数大于 1 时启用 |
| 一个 `EVENTS_{p}` 的登记封存时，规则服务的其他分区明显变慢，约 2～3 秒才处理一批，流量大时积压 | 0391 | 封存分区的消息不能登记，`services/rule/internal/service/workflow/consumer.go` 的 `handle` 每次都暂停整个消费组约 1 秒。`pkg/mq` 的 `Hold` 只在整个消费者暂停时保留投递，否则会耗尽重试转入死信。建议在 `pkg/mq` 增加按流暂停，封存时只停这一条流 |
| iam、product、device 的 15 个计数与排序列停在双写阶段，读取与配额仍用 `integer` 原列，10 个约束仍为 `NOT VALID` | 0091、0093、0094、0095、0096、0097 | [计数列升级手册](ops/p1-counts-upgrade.md)的后续发布条件都没有执行。软件尚未发布，不需要兼容旧版本，建议把回填、切读和删列合并为一次迁移 |
| KMS 与信封加密没有错误指标，故障只能从间接现象推断 | 0035 | `pkg/crypto`、`pkg/dekstore` 没有指标，iam 设计中两处说法也不一致。按操作与结果增加计数和告警 |
| 审计与数据行中的操作者格式不统一，违反 PG-15 | 0065、0351 | `pkg/mq` 注入的主体 ID 已带 `system:`。alarm 会写出 `service:system:…`，notify 写不带前缀的用户 ID。统一使用 `authz.CreatedBy`，同步修订 MQ-52 |
| 三个订阅类错误没有英文消息，英文客户端收到中文 | 0292、0351 | 缺 `RULE_GROUP_PAUSED`、`RULE_SUBSCRIPTION_RANGE_INVALID`、`RULE_SUBSCRIPTION_QUOTA`。补齐并照 `services/ota/internal/service/errors_test.go` 增加遍历测试 |
| 一个迁移文件并发建 6 个索引，中途失败后重试会跳过残留的无效索引，违反 PG-55 | 0292 | `services/rule/internal/data/migrations/20261227050710_archive_indexes.sql`。用新迁移核对无效索引，不改旧文件 |
| 新建设备后约 10 秒内不能被规则显式绑定，返回的 `RULE_DEFINITION_INVALID` 看不出是设备尚未就绪 | 0258 | 规则目录有具体原因，但预览只返回 reason。增加专门的 reason |
| 上调 argon2id 参数后，同一用户并发登录可能在口令正确时失败，并发改密可能误报冲突 | 0032 | 登录与改密逐字节比较哈希，重新计算哈希后就不相等。计划在 P5 压测后上调参数，在此之前修改 |
| 消费消息的 span 没有 `iot.tenant_id`，不能按租户查找异步链路，违反 OBS-41 | 0035 | `pkg/mq/consumer.go` 只设置 `messaging.*` 属性。单条消费补上，批量消费在规范中写明例外 |
| 对平台租户的用户执行紧急解锁，会在同一租户写两条 `user.unlocked` 审计 | 0031、0035 | `UnlockByUsername` 没有区分平台租户。只写一条并增加用例 |
| 安全策略的 `update_time` 会随权限或部门版本递增而变化，管理员会误以为策略被改过 | 0031 | 单独记录策略的更新时间，或在 proto 中写明含义 |
| 各服务的 NATS 授权包含用不到的 `$JS.API.CONSUMER.DURABLE.CREATE.*` | 0044 | `deploy/nats/nats-server.conf` 有 111 处，新服务仍在照抄。先改消息规范第 13 节，再统一删除并跑授权测试 |
| OpenAPI 文档中的路径参数名错误，例如 `{categorie}`、`{alarmPolicie}` | 0054 | 由 `api/buf.gen.yaml` 的 `expand_slashed_path_patterns` 生成。在 http 注解中显式命名变量 |
| data 服务手写 subject `iot.trace.*`，违反 MQ-14 | 0292 | `services/data/server/consumers.go` 与 `services/data/internal/biz/dlq/registry.go` 各一处。在 `pkg/mq` 增加构造函数 |
| 处理器写来源证明偶尔超时一次就触发 critical 告警 `IotProcessorIngestProofFailure` | 0391 | 单批时限是 50 毫秒（`services/processor/internal/data/plan_verify.go` 的 `verifyTimeout`），告警的 `for` 为 0。隔离全栈冒烟时，机器繁忙的情况下出现 1 次，消息随后重投，386 条上行对账没有缺失。建议区分一次性超时和持续失败，再决定级别 |

### 1.2 测试与工具

| 问题 | 来源 | 现状与下一步 |
|---|---|---|
| 编译缓存为空时，`make ci` 可以耗尽 16 GB 主机的内存 | 0341 | 单元测试与 `lint-go` 并行，后者没有内存限制。设置 `GOMEMLIMIT` 与并行度，并比较前后耗时 |
| 模拟器在 10 万连接时占用 15.8 GB，目标是 4 GiB，仓库自带的配置跑不通 `p2-baseline` | 0108、0243 | 通过那一轮使用的参数没有提交。降低占用或由仓库所有者调整 G5，并提交可用参数 |
| scheduler 的 `TestRecovery` 偶发失败，登记或投递超过 1 秒，或取不到到期时延指标 | 0304、0310、0338、0347 | 待核实，根因未知。先让指标抓取区分失败原因 |
| apigw 的 `TestIdempotencyAccessLog/后端超时` 偶发记录 `released`，预期为 `unknown` | 0361 | CI 中 HTTP 状态为 504，单独启用竞态检测重跑 5 次均通过。需核对 300 毫秒时限到达时是否已转发给后端 |
| apigw 的 `TestRateLimitsValkey` 并行时出现过一次降级 | 0304、0310 | 待核实。在相同负载下记录 Valkey 时延 |
| connector 的 `TestReaperRegistry/standalone` 过期节点数期望 1，实际为 0 | 0350 | 待核实。租约只有 100 毫秒，推测失去领导权后指标被清零。延长租约或轮询指标 |
| connector 的 `TestDomainRedeliveryAndReplay` 在启动节点写入代标记时偶发 Valkey 读超时 | 0352 | 待核实。全仓集成中启动失败，退出清理也超时，单独复测通过。采集并发负载下的写入、刷盘与调度时延，区分环境与实现原因 |
| IAM 用例沿用 250 毫秒的 Valkey 时限，机器过载时失败 | 0341、0352 | `authValkeyCallTimeout` 是常量。参照 0326 对 connector 的处理，在测试中放宽 |
| data 的 `TestIntegrationDLQ/一万条五分钟内完成` 在机器过载时超时 | 0316、0393 | 空闲时约 150 秒，负载 55 时超过 300 秒。每条约 14.4 毫秒，其中 8.8 毫秒是浏览、读取和发布前各核对一次激活代（每次一个事务、三条查询），约 2.4 毫秒是 `pkg/mq/inspect.go` 每次操作前多查一次流信息。可复用流句柄，并把同一批的核对合并到发布前。后者影响重放的安全边界，须单独设计和审查 |
| rule 集成与全仓静态分析并行时，`TestRuleDecisionCrash`、`TestCommandCutover` 和 `TestRuleService` 出现过失败 | 0352 | 待核实。分别未观察到提交、数据库连接超时和发布仍待处理。静态分析结束后同版三个用例均通过，需区分机器资源争用与用例时序问题 |
| `TestSSESharedShutdown/TENANT_DISABLED` 关闭测试服务器超时一次 | 0311 | 待核实。加压复现，检查连接是否及时关闭 |
| `make tla` 偶尔一直不结束，没有任何提示 | 0386 | TLC 自身死锁：主线程做周期检查时等工作线程挂起，工作线程在状态队列上等唤醒，40 分钟只用 4 秒 CPU。出现在 `telemetry-log/Commit.async.violation.cfg`，只见过一次。`scripts/check-tla.sh` 没有时限，可为单份配置设置足够宽的上限，超时后报告配置名并失败 |
| 改动涉及只含集成测试或 Helm 用例的包时，不指定包的 `make test-focus` 报「Go 包枚举失败」，其余改动包的单测也不执行 | 0368 | `scripts/test-focus.mjs` 把带构建标签的包一并传给 `go list`。排除当前标签下没有文件的包并提示，显式指定时仍报错 |
| 改动中有整个目录被删除的包时，不指定包的 `make test-focus` 报「no such file or directory」后退出，其余改动包的单测也不执行 | 0391 | `scripts/test-focus.mjs` 对每个改动目录解析真实路径，目录已不存在时抛出异常。先排除已删除的目录 |
| 在干净的工作树上执行 `make generate`，会改动 device 的 `mock_internal_targets.go`，只有导入顺序不同 | 0347 | 仓库中的文件与当前生成工具的输出不一致。重新生成并提交。`make check-generated` 只核对 proto 产物，把 mock 也纳入 |
| `TestP3ExpandWriter` 失败过一次 | 0313 | 待核实，当时的输出没有保留 |
| TDengine 停机压测要求每条追踪都有淘汰通告，遇到 0328 查明的竞争时会误判失败 | 0328 | `test/load/pipeline/outage_proof.go`。重跑停机场景前改用流首序号 |

## 2. 缺少验证

| 问题 | 来源 | 现状与下一步 |
|---|---|---|
| 数据链路大改后没有重跑 `p2-baseline`，10 万连接、每秒 1 万条的结论只对 2026-12-27 的代码成立 | 0260、0340、0342、0344 | 此后约 20 个提交改过 connector、processor、`pkg/mq` 或 MQTT fork。在两台机器上重跑 |
| processor 和最新值读者的追赶余量不足，产品隔离时逐条写死信吞吐低 | 0347、[0370](0370-telemetry-s0.md) | 单分区每秒 12,500 条，停两分钟后恢复五分钟仍积压约 3.3 万个原始帧。追赶期 270 秒处理 3,540,992 条，约每秒 13,115 条，追平需 17,500 条。每批 1,024 条，去重查询和记录平均分别耗时 19.0、15.5 ms，约占处理周期的 44%。最新值也落后 658 帧。产品隔离后逐条同步确认死信仅每秒 607～697 条。后续分析去重窗口、最新值合并和死信写入，按[切换手册](ops/telemetry-log.md#7-放量前的复测)验证端到端容量 |
| P2 验收没有完成：推送专项 9 个场景、TDengine 停机 30 分钟、200 产品列组合、三个脚本场景 | 0102、0103、0106、0107、0116、0183、0184、0243、0265、0269 | [P2 稳定性演练](ops/p2-stability-drill.md)仍有待执行的项目，[推送设计](design/push.md)第 12 节没有回填。与上一条使用同一环境 |
| data-api 的生产放行条件没有在目标集群验证。读端账号能够写入，补偿措施是上线前提 | 0103、0110、0129、0158、0163、0165、0173、0178、0183、0256 | ADR-0046 与 [P2 升级手册](ops/p2-upgrade.md)第 4 节列出检查表，目前只有单节点 K3s 的结果 |
| P3 的容量、故障注入、分批放量和集群部署都没有执行 | 0245、0258、0265、0267、0269、0309 | 见 [P3 验收](ops/p3-acceptance.md)的未验项，需要专用压测环境 |
| 约 60 份告警手册标注未演练，包括平台管理员每周复核。后者是管理员没有多因素认证期间的补偿措施 | 0044、0093 | 先走通平台管理员复核、首次引导、紧急解锁、白名单恢复和密钥轮换五份 |
| 来源代封存与换代没有全栈演练。来源丢失后只能靠它恢复严格查询 | 0250、0251、0258、0347 | 只有 data 模块的集成测试，登记遥测日志后的离线恢复命令还没有用例。在可回收环境由两名审批角色演练 |
| 九种通知渠道没有真实收件验收，危险动作的目标没有完成接收端去重验收 | 0249、0252、0253、0254、0258 | 两类能力保持关闭。取得测试账号后执行 |
| 单节点高密度接入缺少 30 分钟端到端、三副本回收、慢读和十万 TLS 连接的证据 | 0338、0340、0342、0386 | 补齐之前不能提高连接上限或减少副本。回收前增加墓碑落盘确认后，5 万会话的最坏回收时间估算约 35.6 秒，略超 connector G4 的 35 秒，测三副本回收时一并复测 |
| PATCH 掩码没有端到端用例：省略 `updateMask`、请求体带 `etag`、`etag` 过期 | 0121 | [product 设计](design/product.md)第 17 节要求。补到 `test/e2e/product_script_test.go` |
| 四个跨功能场景没有贯穿用例：混合场景试跑、延迟 30 分钟的通知、订阅重定位时改权限、设备移出后重新加入 | 0266 | 待核实，需先对照现有用例 |
| 升级 SBOM 与签名组件后，发布流程没有运行过 | 0322 | 仓库还没有标签。首次发布前试跑 `.github/workflows/release.yml` |

## 3. 缺少检查

| 问题 | 来源 | 现状与下一步 |
|---|---|---|
| 修改已合入的迁移不会被发现（PG-52）。新迁移的版本号小于已有版本时，空库测试通过，已升级的库会拒绝执行 | 0292、0296 | `migrationlint` 没有与 `main` 比较。比较文件摘要和最大版本号，同时限制每个文件只并发建一个索引 |
| 新增对外 RPC 漏登记网关时不报错 | 0292、0296 | 从描述符枚举带 HTTP 映射的服务，与网关的登记比较 |
| 只改菜单、不递增 `catalog_version` 时测试通过，已同步的租户拿不到新菜单 | 0292、0296 | `TemplatesDigest` 只含角色模板。把菜单也计入摘要 |
| 公共的 Valkey 测试容器没有 ACL，漏配 key 前缀测不出来 | 0292、0296 | `pkg/testutil/valkey.go` 只设置口令。复用 `deploy/valkey/start.sh` 的 ACL |
| 测试库的平台账号是 `NOBYPASSRLS`，生产是 `BYPASSRLS`，权限问题可能漏测 | 0292 | 对照 `apps/iotctl/internal/pginit/init.go` 修改 `pkg/testutil/postgres.go` |
| 写错层级或拼错的配置键被忽略，服务静默使用默认值 | 0292 | `pkg/conf/conf.go` 没有对未使用的键报错。启用后清理现有配置 |
| 跨文件链接与章节锚点没有检查 | 0292、0296 | 加入 `make docs-lint` |
| `load`、`chaos`、`scriptload` 等构建标签下的文件不经过静态检查 | 0292、0351 | `.golangci.yml` 只列了 `integration`、`e2e`、`spike`。补上标签并处理新告警 |
| 轮询条件调用辅助函数时传入外层 `t`，断言失败后要等到超时，约 78 处 | 0350 | `testcheck` 不展开辅助函数。分批改用 `EventuallyWithT` |
| alarm、notify、rule 没有核对表与列注释的用例（TEST-27） | 0292 | 目前表注释齐全。复用其他服务的查询 |
| `protocol` 引入第三方依赖时不报错 | 0292 | `archcheck` 只核对本地模块。拒绝 `protocol/go.mod` 中的 `require` |
| `init()` 副作用、全局可变状态（GO-70、GO-71）和 service 直接引用 data（LAY-23）只靠评审 | 0351 | 目前搜索不到违反 LAY-23 的代码。评估启用 `gochecknoinits`、`gochecknoglobals`，在 depguard 中补 service 层规则 |
| 代码中内嵌的建表语句不在敏感字段检查范围内 | 0350 | 涉及 `pkg/dekstore/migration.go`、`pkg/lro/schema.go` 和 `pkg/mq/outbox`，低优先级 |

## 4. 文档不一致

| 问题 | 来源 | 现状与下一步 |
|---|---|---|
| 消息规范写共用账号「其余放行」，实际只允许冒烟主题和账号自查 | 0035、0292 | 按 `deploy/nats/nats-server.conf` 改写授权表中的这一行 |
| API 规范第 18 节的新增清单缺少网关登记和权限目录两步 | 0292 | 补两项 |
| 第三方许可证清单停在 P2，缺少 alarm、notify、rule、ota，版本也已落后 | 0006、0020、0021、0170、0324 | 发布前重新生成 `docs/security/go-licenses.tsv`，并在发布流程中比对 |
| 可观测性规范写 SLO 规则都由工具生成，实际有 10 个服务手写 | 0292 | 更正规范，或改为全部生成 |
| 测试规范称压测手册「后续编写」，且只列出三个构建标签 | 0292 | 更正 TEST-43、TEST-47 |
| Go 规范与分层规范的检查表写 GO-80、biz 层依赖靠评审，实际已由 forbidigo、depguard 拦截 | 0292 | 更正[Go 编码规范](standards/go-coding.md)第 14 节与[分层规范](standards/layering.md)第 10 节 |
| 反例清单第 5 节的「待补验证」中，监控联验、全栈冒烟和脚本容器用例已经完成 | 0310 | 只保留并发稳定性一项 |
| [部署检查说明](ops/deployment-lint.md)用行号链接 PostgreSQL 规范，已指向无关条目 | 0292 | 改为章节链接 |
| 完成定义中的看板文件名缺少 `iot-` 前缀 | 0292 | 更正 |

## 5. 待仓库所有者决定

| 问题 | 来源 | 现状与建议 |
|---|---|---|
| 对外发布前的事项没有结论：许可证、漏洞报告邮箱、镜像仓库、SDK 分发方式 | 0001、0004、0012、0018、0019、0020、0021、0084、0093、0108、0123、0170 | 没有 LICENSE，`SECURITY.md` 仍为 `security@example.com`，发布流程不能推送镜像。先定许可证，它阻塞其余事项 |
| `main` 没有启用分支保护，检查失败时仍可推送 | 0012、0020、0021、0351 | Git 工作流第 3.1 节要求只经 PR 合入。启用保护，或按实际的本地合入流程修改规范 |
| ADR-0079 与 ADR-0068 仍为「提议」，对应的实现和流程已经在用 | 0293、0344 | 评审后更新状态 |
| 规则增强的 ADR-0073～ADR-0075 待评审 | 0305、0309 | 在依赖新契约的功能放量之前评审 |
| P1 设计的 11 个开放问题仍为待定，代码已按推荐方案实现，以后改变可能不兼容 | 0042、0044、0046、0057、0093 | product 第 20 节 Q3～Q6，device 第 20 节 Q3、Q5、Q6、Q9、Q11、Q12，apigw 第 19 节 Q3。优先确认应用主体的写权限与密钥操作 |
| P2、P3 的多份设计仍标「待评审」或「草稿」，对应服务已经合入 | 0100、0102、0103、0104、0105、0106、0107、0108、0123、0239、0346 | 确认后统一更新状态 |
| 指令日志写入 P99 约 1 秒，是否计入「低于 1 秒」的目标没有结论 | 0243 | data 设计 G2 标注待确认 |
| scheduler 是否保留 Valkey 近端索引。断开 Valkey 后，单租户尖峰仍满足时延目标 | 0105 | 保留则多一份依赖。移除需要新 ADR 部分取代 ADR-0040 |
| processor 与 command 各有一个脚本熔断入口，处置同一故障脚本要操作两次 | 0102 | processor 设计第 20 节 Q1 定在 P2 验收后决定 |
| MQTT fork 的补丁没有向上游反馈，ADR-0020 约定同时提交 PR | 0137、0146、0205 | 决定是否提交，不提交则在 `third_party/mochi-mqtt/README.md` 写明 |
| 10 项历史整数类型告警只写了依据，没有评审结论，每次检查都会输出 | 0091、0093 | 逐项确认后在 `tools/cmd/migrationlint/history.go` 改为已接受 |
| 间接依赖 `vearutop/statigz` 可能已无人维护 | 0042、0044 | 待核实。仍为 2023-07 的 v1.4.0，由 swgui 引入 |
