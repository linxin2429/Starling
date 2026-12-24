# 0157 指令投递与状态机

| 项目 | 内容 |
|---|---|
| 编号 | 0157 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/command.md) C1 至 C9、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

根据 C1 至 C9 的验收要求，为 P2 核心数据链路交付指令投递与状态机。

### 1.2 范围

本次涉及 `services/command`、`configs/command.yaml`、`iotctl outbox requeue` 增补服务名与配套测试。P3 规则动作、P4 设备群任务和其他协议暂不实现。跨组件权限目录、网关登记、部署资源、告警和规模验证由对应记录跟踪。

### 1.3 方案要点

- 在租户事务内按状态、设备与租约推进指令，同步写 `cmd` 事件、审计和定时器意图。以 PG 记录裁决重投与并发操作，以 Valkey 索引加速补发。
- 下发前核对可见性、物模型、会话和去重窗口。区分未写出与回执丢失，保留不确定投递的首次时间。同步等待以已提交结果为准。
- 优雅退出时先关闭 gRPC 入口，保留处理在途同步请求所需的 `command-reply`。覆盖订阅启动期间取消、应答消费者失败和入口关闭后设备在截止时间内返回的场景。
- 隔离列表查询池，按租户限制重试与调用并发，分离终结扫描与状态统计的租约。按设计 C.9 一次补齐 command、scheduler、data 的隔离事件恢复入口。
- 新增 `github.com/sony/gobreaker/v2` v2.4.0（MIT），按 LAY-44 对 scheduler 客户端故障熔断。UUID 与平台身份、存储及事件接口使用同一类型，统一经 `pkg/idgen` 生成和解析。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | services/command |
| API / proto 与事件契约 | 使用现有 P2 契约与权限约定 |
| 数据库 / 迁移与部署 | iot_command 新增指令、广播月分区及定时器意图、审计发件箱、幂等请求、熔断干预。明细表的跨租户访问只读 |

### 1.5 风险与回滚

主要风险是重复投递、过期误重发与依赖故障下的积压。异常时先关闭下发入口并保留应答消费者和终结扫描，待在途记录处理后回退应用与配置。保留已写入的数据，迁移只前滚。

### 1.6 验证方式

迁移、授权、状态转移、并发、恢复和去重场景。按 G1 在创建、下发写出、入队和补发的关键点对测试专用 command 子进程发送 SIGKILL，重启后核对已提交指令在截止时间加 90 秒内终结。按 C9 在真实 JetStream 复投消费消息，核对指令、版本和事务副作用。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

下表以 `services/command/` 为服务内路径的起点，其他目录从仓库根目录起算。

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0157-p2-command.md`、`configs/command.yaml` | 本记录和本地配置 |
| 新增 | `go.mod`、`go.sum`、`cmd/command/main.go`、`conf/{conf,conf_test,load,validate}.go` | 模块依赖、服务和迁移命令、配置与凭据校验 |
| 新增 | `server/{components,drain_test,infra,migrate,server,server_test,trace,wire,workers}.go` | 连接池、签名主体、鉴权、就绪检查、追踪、三组租约、后台任务和应答消费退出顺序 |
| 新增 | `internal/biz/{command,errors,ports,record,usecase}.go` | 九态指令、版本、领域接口、内容与应答归一、主体及幂等检查 |
| 新增 | `internal/biz/{build,create,dispatch,outcome,sync,events,query}.go` | 物模型与参数、创建、两次请求结果合并、同步等待、应答和送达、查询与取消 |
| 新增 | `internal/biz/{broadcast,circuit,finalize,queue,rebuild,register,timer}.go` | 广播汇总、按脚本版本干预、终结、补发、丢失检测、重建、定时器登记和退避 |
| 新增 | `internal/data/migrations/2026122416{0100_create_command,0200_create_command_timer_intent,0300_create_command_request,0400_create_broadcast,0500_create_script_circuit_override}.sql`、`internal/data/migrations/migrations.go` | 五张业务表、月分区、索引、RLS、角色权限及 outbox |
| 新增 | `internal/data/{broadcast_repo,change,circuit_repo,command_repo,data,intent_repo,platform,query,request_repo,stats}.go` | 三个连接池、租户事务、条件更新、审计与消息一致性、平台批处理及统计 |
| 新增 | `internal/data/{auditor,device,downlink,marker,metrics,product,publisher,queue,scheduler,script,session,trace}.go`、`internal/data/{numeric_id,queue}.lua` | 服务依赖、平台任务审计、会话核对、实时消息、队列和数字 ID、可观测性 |
| 新增 | `internal/service/{command,consumers,convert,errors,list,management}.go` | 三个服务的 13 个 RPC、字节数受限的键集分页、四个消费者 |
| 新增 | `internal/biz/{command,fixture,maintenance,request,sync,usecase}_test.go`、`internal/service/{consumers,contract,list}_test.go` | 状态与结果矩阵、租约和时钟、幂等、异常输入、授权、分页与模糊测试 |
| 新增 | `internal/data/{adapters,device,downlink,metrics}_test.go`、`internal/data/{lifecycle,queue,repo}_integration_test.go` | 适配层、权限变化、订阅确认、追踪样本、事务权限和并发、Valkey 恢复 |
| 新增 | `internal/testutil/testutil.go`、`server/{access,downlink,drain,faults,queue,server,upstream}_integration_test.go` | 测试分库、签发方、服务装配、真实中间件、优雅退出、故障注入和替身服务 |
| 新增 | `server/{crash,crash_barrier,crash_process,consumer_replay}_integration_test.go` | G1 子进程强杀、提交与写出屏障、恢复和 C9 四个消费者重放 |
| 修改 | `docs/design/command.md` | §13 补充启动失败、优雅退出时应答消费顺序和退出预算 |
| 修改 | `apps/iotctl/internal/cli/{outbox.go,outbox_integration_test.go}`、`apps/iotctl/internal/outboxops/{config,config_test}.go` | 新增 command、scheduler、data 三个重投目标并核对各分库应用账号的预览与执行 |
| 修改 | `go.work` | 同步工作区模块及本地依赖，按模块独立整理版本与校验和 |
| 删除 | 无 | 无 |

指令和审计均在业务事务内写入 outbox。事务提交后尽力转发相同的事件头与报文到实时通道。服务等待广播订阅与四个消费者初次就绪后接受请求。同步请求先确认应答订阅可用，再并行等待设备与接入节点，超时与应答的先后由租户事务裁决。异步指令记录可能写出的时间，补发受截止时间、设备去重窗口与较新属性设置约束。重建只把本轮持有的代标记改为就绪，补索引后按设备复核同期已取消或淘汰的成员。

### 2.2 与计划的偏差

- 单副本或所有副本同时退出时，如果同步请求还在等待就停止拉取设备应答，会把截止前到达的应答判为超时。因此只保留 `command-reply` 到 gRPC 停止，其他消费者照常停止拉取。沿用现有 gRPC 和服务退出时限。
- 脚本干预的读取、打开和重置通过产品客户端直接核对当前配置，避免本地版本复核限速和广播延迟让旧版本干预通过。普通下发仍使用配置缓存。
- 为让补发和重试的 span 链接原请求，指令表增加非敏感的 `trace_parent`。迁移中的 `qos`、`reply_code` 使用带范围约束的 `bigint`，满足 Squawk 检查，保持 API 和事件字段不变。
- `github.com/sony/gobreaker/v2` v2.4.0（MIT）用于 scheduler 熔断。测试直接使用已有的 `github.com/nats-io/nats-server/v2` v2.15.2（Apache-2.0）复现订阅被拒且仍收到 PONG 的情况。其余依赖沿用仓内版本，见[许可证清单](security/third-party-licenses.md)。
- 跨组件工作分别记录在 [0148 IAM](0148-iam-p2.md)、[0149 网关](0149-apigw-p2.md)、[0150 流及 ACL](0150-p2-streams-acl.md)、[0162 本地部署](0162-p2-compose.md)、[0163 Helm](0163-p2-helm.md) 和 [0164 监控](0164-p2-observability.md)。C9 的统一端到端场景和容量验证见 [0165](0165-p2-e2e.md)、[0166](0166-p2-load.md)。

### 2.3 验证结果

- 在 `services/command/` 以 `GOWORK=off` 执行 `go test -p 1 -race -mod=readonly -count=1 -timeout=120s -tags integration -run '^TestReplyDuringShutdown$' ./server`。单副本在指令已写出且 gRPC 入口关闭后才发布设备应答，修复前 6 秒后返回 `DeadlineExceeded`，修复后返回原指令、成功状态、200 和设备输出。补充必须在 `create_time` 加 6 秒前收到结果的断言，排除截止时回查数据库才成功的情形，改用 `-count=3 -timeout=140s` 连续三轮通过。
- 在同目录执行 `go test -p 1 -race -count=10 -shuffle=on -mod=readonly ./server` 通过，覆盖等待订阅时取消、启动失败、意外退出和 gRPC 收尾顺序。`go test -p 1 -race -mod=readonly -count=1 -timeout=90s -tags integration -run '^TestStack$/^(syncCall|failedScheduler)$' ./server` 与 `golangci-lint run --allow-parallel-runners -j 1 --build-tags=integration ./server` 均通过。
- 在仓库根目录执行 `markdownlint-cli2 --no-globs docs/0157-p2-command.md docs/design/command.md` 和 `git diff --check -- docs/design/command.md`，均通过。
- 在仓库根目录执行 `migrationlint`，新增 command 迁移未产生诊断。
- 在 `services/command/` 中以 `GOWORK=off` 执行 `go mod tidy` 及 `go test -p 1 -mod=readonly -count=1 -run '^Test(SubscribePermission|LateWritten)$' ./internal/data ./internal/biz`，通过。连续拒绝的应答订阅已解除，合法订阅仍能收到通知，迟到写回只增加一次版本和尝试计数。
- 在 `services/command/` 使用 `GOWORK=off` 执行 `go mod tidy -diff`、`golangci-lint fmt ./...` 和 `golangci-lint run --allow-parallel-runners --build-tags=integration ./...`，通过，静态检查无诊断。
- 在同目录执行 `go test -mod=readonly -race -count=1 -shuffle=on -covermode=atomic -coverprofile="$TMPDIR/unit.out" -timeout=360s ./...`，通过。单测覆盖率为 biz 87.1%、service 83.4%、conf 96.2%。
- 执行 `go test -p 1 -mod=readonly -count=1 -race -shuffle=on -covermode=atomic -coverpkg=./... -coverprofile="$TMPDIR/integration-new.out" -tags=integration -timeout=360s ./...`，通过。将结果命名为 `integration.out` 后执行 `go tool cover -func="$TMPDIR/integration.out"`，全模块语句覆盖率 88.5%。
- PostgreSQL 17 集成验证覆盖空库和重复迁移、表列注释、RLS、分区裁剪、部分索引、八路并发、提交时失败、写出后事务回滚、应答晚于超时以及实时事件与 outbox 的报文和追踪头一致性。执行计划检查在小数据集上关闭顺序扫描与显式排序以核对索引适用性。
- 真实 NATS、Valkey 8 与服务装配测试覆盖设备先应答、接入节点回执迟到、节点订阅中断、调度失败、`CLIENT PAUSE` 后恢复、两节点广播部分与零收件人结果、脚本名额耗尽和失效事件缺失时的版本与租户检查。每种队列情形创建 100 条指令，保留全部索引、删除部分成员和 `FLUSHALL` 后，均逐批核对设备收到的 ID 与内容顺序。调度替身验证首批延时与每批 5 条、续批间隔 1 秒的登记参数，再主动投递定时器消息。
- 在 `apps/iotctl/` 执行 `GOWORK=off go test -mod=readonly -race -count=1 -shuffle=on -covermode=atomic -coverpkg=./internal/cli,./internal/outboxops -coverprofile="$TMPDIR/iotctl.out" -tags=integration -timeout=150s -run 'TestScope|TestOutbox|TestConnection' ./internal/outboxops ./internal/cli`，通过。三个 P2 分库使用 `pg init` 初始化的各自应用账号，验证跨租户隔离、预览不修改、执行一次及重复操作幂等。
- 在根目录执行 `diffcover -base HEAD -dir "$TMPDIR" -module-root github.com/linxin2429/Starling -min 80` 通过。取报告中本次变更文件，command 为 3428/4022、iotctl 为 3/3，合计 85.24%。`git diff --check` 检查本次修改的 iotctl 文件通过。
- 在 command 模块分别对 `FuzzParseMessageID`、`FuzzReply`、`FuzzFilter` 和 `FuzzContent` 执行 `go test -mod=readonly -run '^$' -fuzz "^Fuzz${target}$" -fuzztime 4s -parallel 1 -timeout=3m "$module"`。前两项在 `./internal/biz`，后两项在 `./internal/service`，共执行 89015 次，均通过。执行 `go run -mod=readonly ./cmd/command version`，正确输出组件名和 Go 1.27.5。
- 在 `apps/iotctl/` 执行 `GOWORK=off golangci-lint run --allow-parallel-runners --build-tags=integration ./internal/cli ./internal/outboxops`，无诊断。
- 再次执行 `go test -mod=readonly -race -shuffle=on -count=10 -run '^Test(SubscribePermission|SyncWait|DispatchFailureAfterTimeout|RequestReplay|LateWritten|CircuitUsesCurrentVersion)$' ./internal/data ./internal/biz` 通过，覆盖订阅确认、应答竞态、幂等和脚本目标复核。

按 0165 的首轮分组，在独立双节点 Compose 环境中执行 `make e2e`。`TestCommand` 通过，未跳过。

在 `services/command` 执行 `GOWORK=off GOMAXPROCS=1 go test -mod=readonly -race -count=1 -p 1 -tags integration -timeout=4m -run '^TestStack$' -v ./server` 通过，耗时 34.001 秒。SEC-56 补齐三种持合法参数的广播拒绝及跨租户、部门外资源的查询和取消。先用成功的单播和广播确认下行观测有效，再对 17 个拒绝请求逐一核对两租户的 PostgreSQL 指令与广播记录、NATS `iot.down.*` 同步订阅的消息及丢弃计数。

在 `services/command` 使用 `GOWORK=off GOMAXPROCS=1` 执行以下验证。

- `go test -p 1 -race -mod=readonly -count=1 -timeout=280s -tags integration -v -run '^TestCommandCrashRecovery$' ./server` 和 `go test -p 1 -race -mod=readonly -count=1 -shuffle=on -tags integration -covermode=atomic -coverpkg=./... -coverprofile="$TMPDIR/full.out" -v ./server` 均通过。后者用时 171.435 秒，无跳过。两轮分别在创建事务中、提交后编码前、补发写出后、首次写出后和入队后强杀 5 个子进程。未提交请求重试成功，6 条已提交指令中 3 条已向调用方返回成功。停机期间的 2 条应答恢复后生效，其余 4 条由默认终结扫描过期。两轮最迟分别在截止后 58.607 秒与 58.134 秒终结，满足 G1 的 90 秒上限。原请求标识重放结果一致，队列清空。
- `go test -mod=readonly -race -p 1 -count=3 -shuffle=on -tags=integration -timeout=240s -run '^TestCommandConsumerReplay$' -v ./server` 通过，耗时 32.460 秒。对四个消费者反向投递、重复投递并从真实死信流按 MQ-58 恢复。每轮 4 条指令各尝试 1 次，终态均成功，修订号均为 5。逐一比对 PostgreSQL 发件箱与 JetStream 的 20 条原始事件，内容相同，死信清空。
- `golangci-lint run --allow-parallel-runners -j 1 --build-tags=integration ./server` 零告警。

按本次交接要求，与收尾批次共用完整交付快照的 `make ci` 结果。静态检查、文档渲染、竞态测试、覆盖率门禁与密钥扫描通过。

### 2.4 遗留问题与后续事项

- 服务装配测试使用 PostgreSQL、Valkey、NATS 和带内部令牌校验的上游替身。G1 使用真实单副本进程，C9 在测试内按协议重放。设备端、脚本执行池、网关、调度服务及运维 API 的全链路表现由 0165 与 0166 单独验证。
- 沿用 0123 决议，下发全量审计，已发布的 outbox 记录保留 24 小时。P5 复核审计容量。
