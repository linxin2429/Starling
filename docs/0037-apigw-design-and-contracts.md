# 0037 P1 apigw 设计与契约

| 项目 | 内容 |
|---|---|
| 编号 | 0037 |
| 日期 | 2026-12-05 |
| 阶段 | P1 |
| 状态 | 已完成（设计稿与契约已按第 1 轮五视角评审修订；ADR-0031、ADR-0032 与设计第 19 节 Q1、Q3～Q5、Q7 待所有者决定） |
| 关联 | 总体设计 §2、§5.5、§5.8、§5.10、§6「apigw / push」、§7.4、§10 P1；[iam 设计](design/iam.md) §4 D5、§5.2、§6.1、§6.3、§6.4、§9.2、§9.3、§10、§14、§20 Q6、N-7、N-13、N-14；ADR-0018、ADR-0023、ADR-0025～0028；新增 ADR-0031、ADR-0032；遗留 L-07、L-15、L-31（[0021](0021-p0-completion-handoff.md)） |

## 一、计划

### 1.1 背景与目标

iam 的 P1 实现（0026～0035）已完成，P1 下一步是北向入口 apigw。iam 设计第 9.3 节与遗留 N-7、N-13、N-14 把吊销表、租户封禁、代租户、按目标签发受众、客户端 IP 还原、AK 缓存与 iam 的 REST e2e 交给了 apigw；API-82 与 iam Q6 把幂等去重位置、L-07 把 OpenAPI 聚合方式留给 apigw 设计决定。调查还发现 grpc-gateway v2.33.0 的默认行为（无条件转发 `Authorization` 与 `X-Forwarded-For`、采信 `Grpc-Timeout`、允许方法覆盖与 form POST 回退、回传后端 metadata）与 API-143、SEC-67 冲突，ADR-0026 约定的吊销表重建方式需要临时 consumer。

目标：

1. 完成 `docs/design/apigw.md`（深度与 iam 设计相当），给出可落地到具体 pkg API 的设计结论与任务拆分。
2. 以新 ADR 解决吊销表、租户封禁表与 nonce 表的丢失检测与恢复（部分取代 ADR-0026 约定 4 末项，并从 ADR-0026 约定 6 的订阅方中去掉 apigw）。
3. 以新 ADR 解决代租户读操作的业务审计（SEC-51，部分取代 ADR-0028）。
4. 冻结 apigw 需要的错误原因契约（能本次提交的部分，含网关传输类 reason 的固定 HTTP 状态），并同步修订与结论不一致的规范与 iam 设计文字。

### 1.2 范围

- **做**：
  - 新建 `docs/design/apigw.md`；
  - 新建 ADR-0031、ADR-0032 并更新 ADR 索引；
  - 新建 `api/proto/iot/apigw/v1/errors.proto`（`ApigwErrorReason`：`APP_IP_DENIED`、`IDEMPOTENCY_KEY_REUSED`），在 `api/proto/iot/common/v1/errors.proto` 新增 `ROUTE_NOT_FOUND`、`METHOD_NOT_ALLOWED`、`REQUEST_BODY_TOO_LARGE`；在 `annotations.proto` 新增枚举值选项 `(iot.common.v1.http_status)`（51004），为后两项标注 405 / 413；`tools/internal/errorenum`、`tools/cmd/errcodes` 读取并校验该选项；执行 `make proto` 并提交生成代码与 `docs/api/error-codes.md`；
  - 同步修订：总体设计 §2 apigw 行、§5.5 Valkey 前缀、§7.4 日志分工；`api-design.md` 的 API-16、API-82（含时序图）、API-143；`messaging-nats.md` MQ-19 例外说明、第 9 节 apigw 消费者与第 13 节 apigw 授权；`error-codes.md` 第 3 节网关错误表、ERR-07、`grpcx.FromError` 兜底规则；`logging.md` LOG-01 例外、第 8 节与 LOG-71；`standards/README.md` 第 5 节过时条目；iam 设计 §4 D5、§5.2、§6.1、§6.3、§6.4、§8.5、§9.1、§9.3、§10、§13、§14、§20 Q6 与附录 A N-7、N-13、N-14。
- **不做**：
  - 任何业务 Go 代码（`services/apigw` 模块、pkg 补强均在后续任务 0038～0044）；本次只改动错误码文档生成工具；
  - `iot.authn.v1.AuthnErrorReason` 的两个新值（`SESSION_REVOKED`、`TOKEN_REFRESH_REQUIRED`）：`pkg/authn` 的一致性测试遍历该枚举，proto 与哨兵错误必须同一提交加入，放在 P-B；
  - iam 对外 proto 的 `openapiv2_swagger` 选项与 `ip_allowlist` 注释修订（T5）；
  - 部署配置（compose、Valkey ACL、`deploy/nats/nats-server.conf` 的 apigw 授权收紧、`.env.example`）、iam `internal.callers.apigw` 默认值收紧与可观测资产（T6）。

### 1.3 方案要点

- 设计结论按主会话给出的 15 项方向（D-1～D-15）落实，偏离之处在设计文档「关键设计决策」写明理由：
  - D6：`apigw-dom-tenant` 增加 `dom.iam.tenant.created`，使租户表完整，代租户可校验目标租户存在；
  - D7：AK 来源 IP 白名单从验签之前移到 HMAC 之后、nonce 之前，保护白名单配置；
  - D10：响应可输出 `SENSITIVITY_SECRET` 字段的路由不保存响应体，重复请求返回 `CONFLICT`；匿名路由忽略 `Idempotency-Key`；超时与中途断连记为结果未知；
  - D11：令牌类新原因放 `iot.authn.v1`，网关传输类放 `iot.common.v1`，只有 apigw 专有判定放 `iot.apigw.v1`。
- ADR-0031：吊销表「纪元 + 强制刷新」、封禁表「同步标记 + 全量重建」、两个 durable 以 `DeliverNew` 创建并在将新建或有缺口时重置纪元 / 使封禁表失效；吊销键与纪元以 hash tag `{rev}` 同 slot；消费者 ack 前 `WAITAOF`；纪元兼作 nonce 表恢复纪元；DLQ 自动处置；apigw 不订阅 `dom.iam.permission.changed`。
- ADR-0032：apigw 对代租户请求中后端不审计（`audit = false`）的方法写业务审计，同步发布并等待 PubAck，失败即拒绝。
- 任务拆分：P-B（0038）→ T1（0039）→ T2（0040）/ T3（0041）/ T5（0043），T3 → T4（0042），T2 / T4 / T5 → T6（0044）。

```mermaid
flowchart LR
  D["0037 设计与契约"] --> PB["P-B 0038 pkg 补强"]
  PB --> T1["T1 0039 骨架与转码"]
  T1 --> T2["T2 0040 吊销、封禁与代租户"]
  T1 --> T3["T3 0041 AK/SK"]
  T1 --> T5["T5 0043 OpenAPI"]
  T3 --> T4["T4 0042 限流与幂等"]
  T2 --> T6["T6 0044 部署与 e2e"]
  T4 --> T6
  T5 --> T6
```

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无业务代码改动；iam 设计文字同步（不改 iam 行为） |
| API / proto | 新增 `iot.apigw.v1.ApigwErrorReason`；`iot.common.v1.CommonErrorReason` 新增 15～17 三个值；`iot.common.v1` 新增枚举值选项 `http_status`（扩展号 51004），`METHOD_NOT_ALLOWED`、`REQUEST_BODY_TOO_LARGE` 标注 405 / 413（均为兼容性新增，`buf breaking` 通过）；`docs/api/error-codes.md` 重新生成，两行显示 405 / 413 |
| 工具 | `tools/internal/errorenum` 读取 `http_status`；`tools/cmd/errcodes` 用它填写「HTTP 状态」列，并校验只出现在 `CommonErrorReason`、取值 400～599（ERR-07） |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无新领域事件；`apigw-dom-tenant` 的过滤增加 `dom.iam.tenant.created`（规范登记，T2 实现）；apigw 发布业务审计 `audit.apigw.delegation.access`（ADR-0032，T2 实现），保留 `audit.apigw.>` 发布授权 |
| 配置 / 部署 | 无（规范中登记的 Valkey 前缀与 NATS 授权收紧由 T6 落地；在此之前 `deploy/nats/nats-server.conf` 中多余的 apigw 授权保持不变，不影响运行） |

### 1.5 风险与回滚

- 规范先于实现修订（API-143、API-82、LOG §8、messaging-nats §13）：在 T1～T6 落地前，代码与规范存在已登记的差距（见设计第 18 节与 `standards/README.md` 第 5 节）。
- `CommonErrorReason` 新值与 `http_status` 选项尚无运行时代码使用：`pkg/httpx` 仍以字面量产生同名 reason（类别差异与固定状态由 P-B 修正），不影响运行。
- 回滚：撤销本次提交即可（只有文档、proto 新增值与选项、生成代码与错误码文档工具）。

### 1.6 验证方式

- `make proto`、`make lint-proto`（buf lint / format、api-linter、reason 唯一与错误码文档一致）；
- `make lint-breaking`（与 `main` 比较）；
- api 模块 `go build ./...`、`go test ./...`；tools 模块 errcodes 与 errorenum 的单测与 golangci-lint；
- `make docs-lint`（markdownlint、Mermaid 渲染、改动记录命名）。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/design/apigw.md` | apigw 服务设计（模板全部章节 + 配置、包结构、测试策略、任务拆分、附录 A） |
| 新增 | `docs/adr/0031-apigw-state-loss-detection-and-recovery.md` | ADR-0031（提议）：丢失检测与恢复、`WAITAOF`、nonce 恢复、DLQ 自动处置、apigw 不订阅权限变更广播 |
| 新增 | `docs/adr/0032-apigw-delegation-read-audit.md` | ADR-0032（提议）：代租户读操作由 apigw 审计 |
| 新增 | `api/proto/iot/apigw/v1/errors.proto` | `ApigwErrorReason` |
| 新增 | `api/gen/go/iot/apigw/v1/errors.pb.go`、`errors_errors.pb.go`、`api/gen/openapi/iot/apigw/v1/errors.swagger.json` | 生成代码 |
| 新增 | `docs/0037-apigw-design-and-contracts.md` | 本改动记录 |
| 修改 | `api/proto/iot/common/v1/annotations.proto` 及 `api/gen/go/iot/common/v1/annotations.pb.go` | 新增枚举值选项 `http_status`（51004） |
| 修改 | `api/proto/iot/common/v1/errors.proto` 及 `api/gen/go/iot/common/v1/errors{,_errors}.pb.go` | 新增 `ROUTE_NOT_FOUND`、`METHOD_NOT_ALLOWED`（`http_status` 405）、`REQUEST_BODY_TOO_LARGE`（`http_status` 413） |
| 修改 | `tools/internal/errorenum/errorenum.go`、`errorenum_test.go` | `FieldHTTPStatus`、`HTTPStatusOption`、`ValidHTTPStatus` 与单测 |
| 修改 | `tools/cmd/errcodes/main.go`、`main_test.go` | 「HTTP 状态」列优先取 `http_status`；说明句改写；ERR-07 校验（只允许 `CommonErrorReason`、400～599）与单测（有标注、无标注、非 common 枚举误用、越界） |
| 修改 | `docs/api/error-codes.md` | `make proto` 重新生成（`METHOD_NOT_ALLOWED` 405、`REQUEST_BODY_TOO_LARGE` 413） |
| 修改 | `docs/adr/README.md` | 登记 ADR-0031（取代范围含 ADR-0026 约定 6 中的 apigw）、ADR-0032（部分取代 ADR-0028），下一个可用编号 0033 |
| 修改 | `docs/architecture/platform-design.md` | §2 apigw 职责措辞；§5.5 登记 `iot:apigw:*` 与 apigw 的 ACL 前缀；§7.4 日志分工注明代租户审计例外 |
| 修改 | `docs/standards/api-design.md` | API-16、API-82 与时序图（apigw 统一幂等、三类结果与 `outcome_unknown`、预算、后端返回可重试状态时必须已回滚）、API-143 |
| 修改 | `docs/standards/messaging-nats.md` | MQ-19 例外限定为使用 `pkg/authz` 的服务副本；第 9 节 apigw 两个 durable 的过滤、起始位置与缺口处理；第 13 节 apigw 授权（保留 `audit.apigw.>`，删除 `permission.changed` 订阅与 `STREAM.INFO.AUDIT`） |
| 修改 | `docs/standards/error-codes.md` | 第 3 节网关错误表与 `http_status` 标注说明；ERR-07；`grpcx.FromError` 对无 ErrorInfo 的超时 / 取消的映射 |
| 修改 | `docs/standards/logging.md` | LOG-01 增加代租户读审计的例外（ADR-0032）；第 8 节访问日志级别与字段、LOG-71 |
| 修改 | `docs/standards/README.md` | 第 5 节两条过时的待补齐项改为当前差距 |
| 修改 | `docs/design/iam.md` | 与 apigw 设计结论同步的文字（见 1.2；本轮另改 §4 D5、§5.2、§6.3 时序图与说明、§6.4 时序图、§9.3、§10 事件表与 `user_token`、§14 padm 审计、Q6） |

### 2.2 与计划的偏差

**第 1 轮评审（安全、契约、可实施性、可靠性、规范五个视角，共 51 条，全部经核实确认）的处理**。重复或相互冲突的条目合并处理，未采纳的写明理由：

| 条目 | 主题 | 处理 |
|---|---|---|
| 1、18 | path length fallback 让 form POST 进入 GET handler，认证查表错位、可稳定制造 500 | 已改：P-B 同时设置 `WithDisableHTTPMethodOverride` 与 `WithDisablePathLengthFallback`；D2 写明查表前提，D3、§1、§8.3、STRIDE T / D / E、§16、T1 同步；§5.2 示例改为 `GET /api/v1/users:batchGet`；「路由表缺项」保持 500（禁用回退后重新成为真正不应出现的内部错误） |
| 2、29 | Cluster 下纪元与吊销条目分属不同分片，丢失检测失效 | 已改：吊销键改用 hash tag `{rev}`，占位符统一为 `<…>`；ADR 约定 1、6 改为「同一 slot」；§11 写明吊销 slot 是固定热点。偏差：条目 2 写「pipeline 只发往一个节点」，按条目 29 改为「最多两个分片」（封禁哈希不在 `{rev}` slot） |
| 2、30 | 宕机或主从切换丢失最近写入，纪元仍在 | 已改：ADR 约定 7，两个消费者与纪元覆盖在 ack 前 `WAITAOF 1 <durable_replicas>`（取条目 2 的副本数配置，覆盖切换；条目 30 的 `WAITAOF 1 0` 只覆盖单节点）；§12 新增宕机行、改写切换行；Q1 收窄为配置风险。偏差：条目 2 的「启动时用 `INFO replication` 自检、不足则拒绝就绪」未采纳：`INFO` 属于 `@dangerous`，被 `APP_CMDS` 排除；就绪已改为不依赖 Valkey（条目 36）；且该检查只能发现「配置高于拓扑」，发现不了要防的「配置低于拓扑」。改为生产配置校验 `durable_replicas` ≥ 1，副本不足时 `WAITAOF` 计数不足、消费停滞由 `IotApigwDomainConsumerStuck` 发现。条目 30 的「Valkey 角色变化告警」因切换已由 `WAITAOF` 覆盖而未加；`state_store.durable_replicas` 放在 `state_store` 下（两个消费者共用），不叫 `revocation.durable_replicas` |
| 3 | 出站 TokenSource 无主体时兜底为服务令牌（fail open） | 已改：认证结果只有「主体 / 匿名标记」两种，两者都没有返回 `INTERNAL` 并计数告警（D3、§3 管线、§5.3、§13、§14、§16、T1） |
| 4、45 | 代租户读操作没有业务审计（SEC-51） | 采纳条目 4 的方案 (a)：新增 ADR-0032，apigw 对 `audit = false` 的代租户请求同步发布审计、失败 503；保留 `audit.apigw.>`；LOG-01 增加例外说明；iam.md、总体设计同步；测试放 T2。条目 45 的「登记 SEC-51 偏差（Q7）」未采纳：两条冲突，条目 4 直接消除偏差，条目 45 只登记偏差。补充：P1 中 `audit = false` 的已认证方法都是 GET，路由表单测断言已认证非 GET 都带 `audit = true` |
| 5、34、41 | 消息进 DLQ 后依赖人工兜底 | 已改：P-B 增加 `ConsumerSpec.OnDeadLetter`；吊销 → 自动覆盖纪元；吊销事件超过 `entry_ttl` 跳过、重投覆盖 `entry_ttl`（MaxDeliver 260，退避 1s～5s）；租户 MaxDeliver 240（约 2 小时）。偏差：条目 5 与 34 的「租户 DLQ 时删除 `_synced`」按条目 41 改为在已同步的表上直接全量重建（按版本合并本身安全，删除会造成全局 503）；条目 41 的「滚动重启」改为自动重建；条目 34 的独立指标 `iot_apigw_revocation_events_expired_total` 并入 `iot_apigw_revocation_events_total{result="expired"}`；可选的周期对账（`tenant_state.resync_interval`）采纳，用来兜住进程内标记丢失 |
| 6 | 令牌实际寿命不受 apigw 约束 | 已改：P-B 让 `Verify` 拒绝缺 `iat` / `exp` 或 `exp − iat > ttl` 的令牌；§10、§13、§17 发布清单、ADR 约定 2、iam.md §10 同步；T6 `conf_test` 比较两边 `ttl` |
| 7、39 | 随机 AK 洪泛放大到 iam；时序侧信道表述不实 | 已改：缓存未命中先做租户段预过滤（`_synced` 缺失 503，取条目 7；条目 39 的「跳过预过滤」未采纳，因为验签后仍会因 `_synced` 缺失 503）；回源限额采用条目 39 的 `akres` IP 层 + 每副本全局令牌桶（取代条目 7 的每副本并发上限，二者择一以免重复机制）；指标 `precheck_rejected`、`throttled` 与告警 `IotApigwAccessKeyResolveThrottled`；侧信道改为「AK 是否存在不作为安全边界」。预过滤遇到未知租户不触发重建（未认证请求不得驱动重建） |
| 8、25 | 可回放判定把 INPUT_ONLY 字段算入；判定归属 | 已改：只计可能输出的 SECRET 字段；判定在 T1 的 `routes.go` 计算并配一致性测试，T4 只按路由值使用（条目 8 第 5 点按条目 25 改写） |
| 9、43 | 与仍有效的 ADR-0026 约定 6 冲突 | 已改：并入 ADR-0031（背景第 4 点、取代范围、约定 9、确认方式），ADR 索引与引用处补 ADR-0031 依据；MQ-19 改为「使用 `pkg/authz` 的各服务副本」 |
| 10 | 伪造的极大版本租户事件永久阻断封禁 | 已改：事件跳变上限 `tenant_state.max_version_jump`（全量重建不设上限）、STRIDE T、剩余风险（编号用 R-7，不用 Q-data-api）、指标与告警、测试 |
| 11 | 停用目标租户的代租户写无人拦截 | 已改：目标停用时 GET 放行、非 GET `TENANT_DISABLED`，不改 iam 契约 |
| 12 | 未知租户不回源 | 已改：代租户目标与本人租户都按「触发重建并有界等待」处理，新增 `tenant_state.unknown_wait`、`trigger="unknown_tenant"`、`IotApigwUnknownTenant` |
| 13 | iam.md 同步不完整 | 已改：D5、§5.2、§6.3 时序图与说明、§6.4 时序图 |
| 14、27、49 | ADR-0031 引用章节错误 | 已改：取条目 49 的列表（5.1、5.6、5.7、6.1、6.2、7.1、9、12） |
| 15、26、42 | 错误码文档把 405 / 413 标成 501 / 400 | 已改，在本次完成（条目 15、42；条目 26 主张归入 P-B，未采纳，以免对外文档带着错误状态码发布）：新增 `http_status` 选项与标注、errorenum / errcodes 读取与校验、ERR-07、重新生成文档。偏差：条目 26 的「protoc-gen-go-errors 生成 `HTTPStatus()` 方法」未做，P-B 的 `ErrorWriter` 直接从枚举描述符读取选项，同样只有一个事实来源 |
| 16 | T6 无权修改 iam 的 callers 默认值 | 已改：T6 文件归属加入 iam conf、conf_test 与 iam.md 两行 |
| 17、19、32 | 504 / 5xx / 取消时释放占位导致重复执行 | 采纳条目 19、32 的「结果未知」状态 `u`（条目 17 明确不改机制，与之冲突；条目 17 自己也指出真正关闭需要 24 小时的结果未知记录与新的 `idempotency_state`，即本方案）：判定依据取条目 19 的 stats 探针（`OutPayload` / `InTrailer`），客户端断开取条目 32 的 `WithoutCancel` 转发（不把 499 记为未知）；`record_failed` 指标与告警、R-5 扩写、API-82 同步。条目 17 的措辞修改按新机制改写（iam Q6、D10 理由、§5.5 说明），其 R-6 被 R-5 覆盖，未单列 |
| 20、28 | 幂等记录可写满共享 Valkey | 已改：两级字节预算（租户 + 全局，GCRA，按 KiB 计，每条至少 1 KiB，因此同时限定条数），acquire 前 n = 0 检查、耗尽 429（`idempotency_state = quota_exhausted`）、超出字节预算改记不可回放；`max_response_bytes` 默认 64 KiB；§11 改为上限；`IotInfraValkeyMemoryHigh`、Valkey 写满失败模式与 runbook；Q7 / G-N-9 登记共用 Valkey 的隔离问题。偏差：默认预算取租户 16 MiB、全局 128 MiB（条目 28 建议 8 / 64 MiB），因为正常负载约 85 MiB / 天已超过 64 MiB 的稳态速率；本地 `configs/apigw.yaml` 取 32 MiB；条目 20 的独立条数配额并入最小 1 KiB 计费；按租户的看板指标违反 OBS-11，改为经访问日志定位；条目 20 的「收窄可缓存的 4xx」为可选项，未做 |
| 21、36 | durable 确保回调失败语义；依赖故障阻塞就绪 | 已改：合并为 `ConsumerSpec.OnGap`（创建或拉取之前调用，覆盖「将新建」与「序号缺口」），确保在 `Run` 内退避重试；就绪只含路由表与 JWKS（取条目 36）。偏差：条目 21 的 `Ensured()` 未加（就绪不再依赖它），改为 `iot_mq_consumer_ensure_errors_total` 纳入停滞告警 |
| 22、35 | `_rebuild` 令牌互相作废、重建中状态请求不可见 | 采纳条目 22 的 `_gen`（`HSETNX` 共用，无 superseded）；条目 35 的「保留 `_rebuild` 并定义 superseded 就绪规则」与之冲突未采纳，其请求只读 `_synced`、已同步表自环、相关测试均已纳入 |
| 23 | 本地超时 / 取消的 reason 不是登记值 | 已改：P-B grpcx 映射、§8.4、T1 测试、error-codes.md 补一句 |
| 24 | `BuildRoutes` 依赖 server 包类型无法编译 | 已改：`BackendSpec` / `ServiceSpec` 导出到 service 包 |
| 31 | nonce 表丢失可重放 | 已改：ADR 约定 8，纪元兼作 nonce 恢复纪元（2 × 时间窗）；R-6 |
| 33 | Valkey 单次调用耗时无上限 | 已改：代码常量 `stateValkeyCallTimeout = 200ms`，§11 附加延迟、§12、测试 |
| 37 | 刷新与登录共用 IP 桶 | 已改：`anon_refresh` 单独计数、匿名限流类别、§11 尖峰估算、ADR 负面第 1 条、G-N-8 |
| 38 | `ResolveAccessKey` 超时被请求截止时间覆盖、singleflight 共享取消 | 已改：解耦的 ctx、1s 总预算、`DoChan` |
| 40、48 | 消费者卡住无告警；租户封禁无生效延迟指标 | 已改：取条目 40 的 `IotApigwDomainConsumerStuck`（未投递 + 未确认，覆盖两个 durable）与 `IotApigwDomainConsumerNak`；取条目 48 的 `iot_apigw_tenant_state_lag_seconds` 与 `IotApigwTenantStateLagHigh`、G4 验收与 e2e 期限。偏差：条目 48 的「改名为 `IotApigwConsumerLagHigh`（积压 > 100）」被条目 40 更灵敏的停滞告警取代 |
| 44 | HTTP 耗时 histogram 超出 OBS-12 | 已改：北向专用桶、P-B `WithDurationBuckets` 与 `method` 归一、G-N-6 按 histogram 计算 |
| 46 | 指标归属不清 | 已改：T1 集中定义 `metrics.go` 并预置 0，T2～T4 验收断言计数 |
| 47 | 安全用例无归属 | 已改：拆为白盒（T1）与黑盒 `test/e2e/security/apigw_test.go`（T6） |
| 50 | P-B 未负责清理规范中的差距说明 | 已改：P-B 内容与文件归属加入规范清理，验收 `rg -n 'P-B' docs/standards` 无结果；本次规范中的现有写法保留（P-B 完成前它们准确描述差距） |
| 51 | 认证方式标签名与 HTTP 方法标签同名 | 已改：标签改名为 `auth` |

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `make proto` | 通过：reason 全局唯一（错误枚举 4 个、reason 61 个），重新生成 Go 代码与 `docs/api/error-codes.md`（`METHOD_NOT_ALLOWED` 405、`REQUEST_BODY_TOO_LARGE` 413） |
| `make lint-proto` | 通过：buf lint / format、api-linter、错误码文档与 proto 一致 |
| `make lint-breaking`（对比 `main`） | 通过（只新增枚举值、选项与文件） |
| `cd api && go build ./... && go test ./...` | 通过 |
| `cd tools && GOWORK=off go test -race ./cmd/errcodes/ ./internal/errorenum/` | 通过 |
| `cd tools && GOWORK=off golangci-lint run ./cmd/... ./internal/...` | 0 个问题 |
| `cd pkg && go test ./errorx/... ./httpx/... ./grpcx/... ./authn/...` | 通过（新增的公共枚举值与选项不影响现有一致性测试） |
| `make docs-lint` | 通过：markdownlint 0 个问题，Mermaid 全部渲染通过，改动记录与 ADR 命名检查通过 |

未执行：`make ci` 全量（本次只有文档、proto 与错误码文档工具改动，提交前执行）。

### 2.4 遗留问题与后续事项

| 对象 | 事项 |
|---|---|
| 评审 | 第 1 轮修订后的复审；所有者决定 ADR-0031、ADR-0032 与设计第 19 节 Q3～Q5、Q7（含 ADR-0023 的接受）；Q1（`durable_replicas` 与生产拓扑一致）待 P5 |
| P-B（0038） | `AuthnErrorReason` 新增 `SESSION_REVOKED`、`TOKEN_REFRESH_REQUIRED` 与 pkg 补强清单（设计第 18 节，含 path length fallback、`http_status` 驱动的 `ErrorWriter`、grpcx 超时映射、令牌寿命校验、`OnGap` / `OnDeadLetter`、`WithDurationBuckets`）；规范中指向 P-B 的差距说明由 P-B 关闭并清理 |
| T2（0040） | 代租户审计（ADR-0032）及其 e2e 断言 |
| T5（0043） | iam 对外 proto 的 `openapiv2_swagger` 选项；`app_service.proto` 中 `ip_allowlist` 注释改为「签名校验通过后判定」 |
| T6（0044） | `deploy/nats/nats-server.conf` 删除 apigw 的 `$JS.API.STREAM.INFO.AUDIT` 与 `dom.iam.permission.changed` 订阅（保留 `audit.apigw.>`）；Valkey ACL（确认 `WAITAOF` 可用）；iam `internal.callers.apigw` 收紧（G-N-7）；`IotInfraValkeyMemoryHigh` |
| 后端接入前 | G-N-6：HTTP 耗时 histogram 的 (method, route) 组合数超过约 75 时先选定方案 |
