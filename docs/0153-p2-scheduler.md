# 0153 持久定时调度

| 项目 | 内容 |
|---|---|
| 编号 | 0153 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/scheduler.md) S1 至 S4、S6、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

离线防抖、呼叫超时、离线队列补发与过期需要跨进程保留定时器。按 [ADR-0040](adr/0040-scheduler-timers-grpc-and-timers-stream.md) 和 [ADR-0044](adr/0044-scheduler-timer-quota-approximation.md)，登记成功后即使副本退出，过期的定时器也能被接管者投递。

### 1.2 范围

本次实现 `services/scheduler`、`configs/scheduler.yaml`、定时登记、取消和分片投递的配套测试与测量。IAM 目录、基础授权、Compose、Helm 和告警分别由对应配套改动交付。持续时长、cron 和查询留在 P3。核对压测条件时发现 testcontainers 默认关闭 PostgreSQL 的 fsync，扩展测试范围，在 `pkg/testutil` 添加显式开启 fsync 的入口，保留常规集成测试原先的设置。

### 1.3 方案要点

- 按签发服务与租户隔离定时器，批量登记按租户开启事务、排序加锁、依次判定并合并写回。配额在本副本预占，计数有效期取决于耗时和剩余空间，事务失败退回。
- 将 PostgreSQL 作为事实来源，Valkey 近端索引只用于提前唤醒。每一页通过 NATS KV 校验租约，收到 PubAck 后按同一个 fire_id 条件标记。到期后被取消或取代的旧版本由同一事务补入 outbox。
- 每个副本根据能投递的成员数均衡 16 个分片，按任期汇总审计。检查 PostgreSQL、Valkey、NATS 中断与恢复，验证登记、取消和投递不丢失或越权。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | 新增 scheduler 模块、服务和迁移配置，运行与迁移凭据分开 |
| API / proto 与事件契约 | 复用内部 ScheduleTimers、CancelTimers、TimerFired 与 ShardLeaseAuditSummary |
| 数据库 / 迁移与部署 | iot_scheduler 增加 timer、outbox 基础表、RLS、平台限列更新权限，使用既有账号 |

### 1.5 风险与回滚

切换副本时允许重复发布同一 fire_id，需由下游复核业务状态。停用前停止新登记并保存已有数据和流，processor 与 command 按设计降级，升级只前滚。

### 1.6 验证方式

迁移、RLS、并发、分片转移、失败补投与退出。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0153-p2-scheduler.md`、`configs/scheduler.yaml` | 本记录和本地配置 |
| 新增 | `services/scheduler/{go.mod,go.sum,cmd/scheduler/main.go}`、`services/scheduler/conf/` | 独立 Go 模块、serve / migrate / version 入口与配置校验 |
| 新增 | `services/scheduler/server/`、`services/scheduler/internal/service/` | 装配、gRPC 批量接口、服务签发者白名单与拒绝计数 |
| 新增 | `services/scheduler/internal/biz/` | 版本判定、租户事务、配额估计、投递、均衡、清理、单测和模型 fuzz |
| 新增 | `services/scheduler/internal/data/`（含 `migrations/`）、`services/scheduler/testutil/` | 迁移、RLS、仓储、近端索引、发布、租约、审计和集成测试 |
| 新增 | `test/integration/scheduler/`（含 `testutil/`）、`test/load/scheduler/` | 真实进程故障注入、逐个 fire_id 核对、告警和容量验证 |
| 新增 | `pkg/testutil/postgres_integration_test.go` | 分别启动默认数据库和启用刷盘的数据库，查询服务端生效值 |
| 修改 | `pkg/testutil/images.go` | 登记 Prometheus 容器版本，供进程级与联合验收复用 |
| 修改 | `pkg/testutil/postgres.go` | 为需要测量提交持久化开销的场景提供 `StartDurablePostgres` |
| 修改 | `docs/design/scheduler.md` 第 8.4 节和第 12 节 | 登记加锁语句、服务实测和容量假设对照 |
| 修改 | `go.work`、`test/go.mod` | 同步工作区模块及本地依赖，按模块独立整理版本与校验和 |
| 删除 | 无 | — |

### 2.2 与计划的偏差

- 直接交付可运行的 RPC、投递与分片管理，用服务装配测试验证三个组件共同工作。S0 的选举取消修复单列为 0135。S5 的部署与运维文件及联合 e2e 随对应配套改动提交。
- 新增 `iot_scheduler_index_errors_total{operation}`，区分写提示、查提示、修剪提示和维护成员名单的故障。Valkey 客户端使用 0168 的 `cache.WithContextTimeout()`，网络读写与连接池等待共用 50 ms 截止时间。
- `timer.shard` 遵循设计第 8.2 节使用 `smallint`，数据库 CHECK 限定为 0 到 15。按 PG-57 在该列上单独豁免 `prefer-bigint-over-smallint`。
- 复用仓库已有依赖。生产模块以 pgx、GORM 和 goose 访问及迁移 PostgreSQL（MIT），以 go-redis 访问 Valkey（BSD-2-Clause），以 nats.go、gRPC、Prometheus 和 OpenTelemetry 发布、通信和观测（Apache-2.0，其中 Prometheus 与 OpenTelemetry 含 BSD-3-Clause 代码），以 protobuf、google/uuid、x/sync 处理事件、ID 和并发（BSD-3-Clause）。测试使用 testify、testcontainers-go 及其 NATS 模块（MIT）。未引入新的库。

### 2.3 验证结果

服务内命令在 `services/scheduler` 执行，服务级场景在 `test` 执行，均设 `GOWORK=off`。

#### 2.3.1 服务、存储与告警

- 在 `pkg` 运行 `go test -race -count=1 -tags=integration -run=TestPostgresFsync ./testutil` 通过。两个启动入口读取的 `fsync` 分别为 `off` 和 `on`，`synchronous_commit` 均为 `on`。进程级套件另在启动后核对两者均开启。
- `go mod tidy` 完成。`golangci-lint run --allow-parallel-runners --build-tags=integration` 分别检查服务模块的 `./...`、测试模块的 `./integration/scheduler/...`、`./load/scheduler` 和 pkg 模块的 `./testutil`，均为零告警。
- `go test -race -count=1 -shuffle=on -p=2 -tags=integration -covermode=atomic -coverpkg=./... -coverprofile=... ./...` 通过，`go tool cover -func` 汇总为 95.0%。覆盖 RLS、角色权限、索引与锁顺序、提交前后的抢占、流满恢复、投递水位、跨调用方隔离与审计。
- `go test -race -count=1 ./server` 与 `go test -race -count=1 -tags=integration -run=TestScheduler ./server` 通过。验证服务和迁移命令拒绝错误配置，重复升级成功，生产环境拒绝回滚，缺少租约 bucket 或 TIMERS 流时拒绝启动。
- `go test -race -count=1 -cover ./internal/biz` 通过，覆盖率 97.6%。`go test -run='^$' -fuzz=FuzzTimerModel -fuzztime=60s -parallel=1 ./internal/biz` 执行 186346 次，无失败。
- `IOT_TEST_SUITE=scheduler-alerts go test -race -count=1 -tags=integration -shuffle=on -run='TestRecovery|TestSchedulerAlerts' -timeout=12m ./integration/scheduler` 通过。开启刷盘后逐一核对 1001 个应投递的 fire_id，验证 SIGKILL、暂停与清空 Valkey、停机期间登记和重试、重启 NATS、短时切断 PostgreSQL。Prometheus 3.16.0 按部署的 15 秒抓取和规则计算间隔加载 0164 的规则文件。停止 NATS 80.12 秒后触发 `IotSchedulerShardUnowned`，TIMERS 写满 109.01 秒后触发 `IotSchedulerDispatchStalled`，恢复后按原 fire_id 投递。

#### 2.3.2 定时器恢复和配额

- `IOT_TEST_SUITE=scheduler taskset -c 0-7 go test -mod=readonly -count=1 -tags=integration -timeout=20m -run=TestRecovery -v ./integration/scheduler` 通过。两轮各创建 5 万个身份，覆盖到期前后的取消与替换、清空 Valkey、重启 NATS 和发件箱补投递，两个接管时长分别为 12.45 秒与 15.06 秒。含 NATS 中断期间的两次登记，逐个核对 100002 个应投递的 fire_id，未发现遗漏、重复或多投。
- `IOT_TEST_SUITE=load taskset -c 0-7 go test -mod=readonly -count=1 -tags=integration -timeout=20m -v -run=TestDefaultQuota ./load/scheduler` 通过。先写入 995000 条待投递记录，四个进程在不同时间计数，再将 85% 请求交给最后计数的副本。单租户每秒 1700 条持续 12 秒后，拒绝 14504 条，待投递总数 1000928，超出默认上限 0.0928%，低于 G7 的 1%。

#### 2.3.3 容量与查询计划

容量验证运行 `IOT_TEST_SUITE=load taskset -c 0-7 go test -mod=readonly -count=1 -tags=integration -timeout=20m -v -run='TestCapacity|TestShardThroughput' ./load/scheduler`。首轮与编译和集成测试重叠，四组 PubAck 均在 1 秒内收到。后三组的登记、取消 P99 超过 100 ms，千租户未能维持目标速率，单分片试验在准备数据时登记超时。

| 首轮场景 | 登记与取消各自的条数 | 发送耗时 | 登记 P99 | 取消 P99 | PubAck P99 所在桶上界 |
|---|---|---|---|---|---|
| 稳态 | 6000 | 59.93 s | 36.63 ms | 32.56 ms | 100 ms |
| 单租户 | 102000 | 60.01 s | 372.29 ms | 363.38 ms | 500 ms |
| 千租户 | 102000 | 127.26 s | 473.57 ms | 461.13 ms | 200 ms |
| Valkey 断开 | 102000 | 60.76 s | 164.31 ms | 144.59 ms | 300 ms |

第二轮使用相同命令。稳态登记、取消 P99 分别为 54.77、52.95 ms，单租户为 370.96、375.54 ms。千租户在第 8576 批登记超时，后续断开 Valkey 时累计确认数比该组计划多 77，上一组在测量开始时仍有待投递的行。单分片登记未能在计划时刻前完成，未得到吞吐值。

在第二轮单租户场景，向表写入约 11.7 万行时，`pg_stat_user_indexes` 显示身份唯一索引累计回表约 3393 万行。改为按完整身份查找主键后，锁定阶段只用 `id=ANY` 的方案通过单分片预检，2 万条用时 3.068 秒。但未出现在统计信息中的新租户仍有按租户前缀扫描的执行计划。最终按主键顺序物化，锁定时再次检查完整身份。单键查找与单行写入用标量参数。

执行 `go test -mod=readonly -count=1 -race -tags=integration -run=TestPostgres -timeout=7m -v ./internal/data` 通过。覆盖新租户及已有 10 万行的租户各自以 1、8、500 个键查找的执行计划。容量套件在每个场景前等待已提交的定时器投递完成，单独记录各组的索引回表数。

按最终查询方式重复上述 `TestRecovery` 与 `TestDefaultQuota`，将 CPU 掩码改为 `1,3,5,7` 以隔离同机负载。两次强制结束后接管耗时分别为 11.32 秒与 14.22 秒，再次核对 100002 个应投递的 fire_id，结果一致。配额用例拒绝 15168 条，待投递 1000264 条，超出 0.0264%。`go test -mod=readonly -race -count=1 -shuffle=on -tags=integration ./integration/scheduler ./load/scheduler` 通过，按测试套件配置仅执行常规场景。

第三轮以相同命令验证最终查找方式。四组新建业务键的身份唯一索引回表增量均为零。单分片 2 万条同时到期，1.290 秒全部确认，约 15504 条/秒。稳态、单租户和千租户的调用时延仍未达标，实测时并行构建尚未停止，观察到 PostgreSQL 有 25 个连接同时等待 WAL 写锁。

| 第三轮场景 | 发送耗时 | 登记 P99 | 取消 P99 | PubAck P99 所在桶上界 | 1 秒内确认比例 |
|---|---|---|---|---|---|
| 稳态 | 59.93 s | 134.67 ms | 128.83 ms | 200 ms | 100% |
| 单租户 | 60.12 s | 109.30 ms | 105.70 ms | 200 ms | 100% |
| 千租户 | 78.24 s | 273.42 ms | 271.14 ms | 200 ms | 100% |
| Valkey 断开 | 60.00 s | 86.71 ms | 82.27 ms | 200 ms | 100% |

第四轮停止同机编译和其他压测，保持 `fsync=on`、`synchronous_commit=on` 和全部原有断言。测试前 `/proc/pressure/io` 的 10 秒平均值为零。用 `docker inspect` 确认 PostgreSQL 数据目录位于 Docker 本地卷，容器内 `df -T` 显示底层为 ext4。用 `docker run --rm --network none --cpuset-cpus 1,3,5,7 --entrypoint sh postgres:17.11 -ec 'df -T "$PGDATA"; pg_test_fsync -s 1 -f "$PGDATA/pg_test_fsync.scheduler"'` 在同类独立卷测量单次 8 KiB 写，`fdatasync` 为 2.012 ms，`fsync` 为 4.158 ms。实际 `wal_sync_method` 为 `fdatasync`。

使用首轮相同的测试命令，`TestCapacity` 与 `TestShardThroughput` 均通过，用时 271.206 秒。各组请求均成功，四组共 312000 条按原 fire_id 到达，1 秒内确认比例均为 100%。单分片同时到期 2 万条用时 936.138 ms，约 21364 条/秒。完整容量对照见 [设计第 12.1 节](design/scheduler.md#121-p2-服务级复测)。

| 第四轮场景 | 发送耗时 | 登记 P99 | 取消 P99 | PubAck P99 所在桶上界 | 应用池事务抽样平均耗时 |
|---|---|---|---|---|---|
| 稳态 | 59.928 s | 10.89 ms | 8.16 ms | 100 ms | 5.05 ms |
| 单租户 | 60.002 s | 11.12 ms | 10.31 ms | 200 ms | 5.28 ms |
| 千租户 | 60.004 s | 26.58 ms | 25.06 ms | 200 ms | 7.04 ms |
| Valkey 断开 | 60.003 s | 13.22 ms | 12.40 ms | 200 ms | 5.35 ms |

应用连接池事务耗时来自两个副本 `/metrics` 中 `iot_db_tx_duration_seconds{pool="postgres"}` 的抽样，按各组执行期间两次采样间的总耗时与次数增量相除。每组分别覆盖 756、24431、170294、21603 次事务，包含重试时间。

#### 2.3.4 分片和发件箱接管

以下接管时长测试使用常规 PostgreSQL 测试容器，未开启 `fsync`，只用于检查租约换手行为。

- `IOT_TEST_SUITE=scheduler-faults go test -count=1 -tags=integration -run=TestReplicaFailure -timeout=12m ./integration/scheduler` 通过。单副本断开 NATS、两个 PG 连接池、仅平台池时，分别用 13.25、5.88、6.01 秒接管分片与发件箱，之后各观察 60 秒无换手。PG 整体中断 60 秒无换手，恢复后投递成功。
- `IOT_TEST_SUITE=scheduler-faults go test -count=1 -tags=integration -run=TestThreeReplicaIsolation -timeout=10m ./integration/scheduler` 通过。三副本同样三种故障分别用 11.11、5.86、6.01 秒完成接管，两个健康副本各持有八个分片，观察 60 秒无换手。
- `IOT_TEST_SUITE=scheduler-handoff go test -count=1 -tags=integration -run=TestThreeReplicas -timeout=30m ./integration/scheduler` 通过。单向 2 ms 延迟下，三副本正常退出与 SIGKILL 各 20 轮，正常退出最长单分片换手 66.45 ms，强杀后全部接管最慢 15.28 秒。双副本正常退出时最长换手 29.07 ms。

开启刷盘后再运行 `IOT_TEST_SUITE=scheduler-faults,scheduler-handoff taskset -c 1,3,5,7 go test -mod=readonly -count=1 -tags=integration -timeout=45m -v -run='TestReplicaFailure|TestThreeReplicaIsolation|TestThreeReplicas' ./integration/scheduler`。测试进程与 PostgreSQL、NATS、Valkey 均限制在同一组核心。表中为从断开单个副本到其他副本接管全部分片和发件箱的耗时，均在 20 秒以内，后续 60 秒未发生换手。

| 副本数 | NATS 断开 | 两个 PG 池断开 | 仅平台池断开 |
|---|---|---|---|
| 2 | 13.37 s | 6.01 s | 6.01 s |
| 3 | 11.26 s | 6.01 s | 5.86 s |

开启刷盘的故障套件全部通过，耗时 1260.13 秒。三副本正常退出 20 轮，最长单分片停顿 47.67 ms。三副本强制结束 20 轮，全部接管最慢 17.64 秒。双副本正常退出时最长单分片停顿 25.01 ms。均符合 G4。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

分片租约和投递都允许重试。同一 fire_id 的消息超出流去重窗口后仍可能重复，登记方必须复核当前业务状态。长期积压下的分区、物理同步复制对时延的影响继续按设计第 20 节在 P5 复核。
