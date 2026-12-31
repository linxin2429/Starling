# 测试规范

本规范约束平台全部测试的分层、写法、运行方式与门禁，适用于所有模块（`api`、`pkg`、`protocol`、`sdk/*`、`services/*`、`apps/*`、`test`）以及 `tools` 模块中的自研工具。

- 上位约定：[AGENTS.md](../../AGENTS.md) §7；与本规范冲突时以 AGENTS.md 为准。
- 设计依据：[总体设计](../architecture/platform-design.md) §7.8、§7.9、§10、§11。
- 相关规范：[Go 编码规范](go-coding.md)、[分层规范](layering.md)、[错误码规范](error-codes.md)、[PostgreSQL 规范](database-postgresql.md)、[TDengine 规范](database-tdengine.md)、[NATS 消息规范](messaging-nats.md)、[安全规范](security.md)、[完成定义](definition-of-done.md)。

## 1. 约定与门禁

- **必须** / **禁止**：违反即阻断合并；**推荐**：默认遵守，偏离时在改动记录中写明理由。
- 每条规则带编号 `TEST-NN`，评审意见直接引用编号。文中 `pkg/clock`、`testutil` 等辅助包的 API 均为示意，以其 godoc 为准。

| 检查项 | 工具 / 门禁 | 当前状态 |
|---|---|---|
| 单元测试（`-race -shuffle=on`） | `make test`（属于 `make ci`） | 已启用 |
| 覆盖率：`pkg/`、`protocol/`、`sdk/` ≥ 80%，每个服务 / 应用的 biz 各自 ≥ 70% | `make cover-check`（covercheck，属于 `make ci`） | 已启用 |
| 变更行覆盖率 ≥ 80% | `make cover-diff BASE=<基线>`（diffcover，属于 `make ci`，默认基线 `main`；合并单元与集成测试覆盖率；CI cover-diff job 对 PR 以目标分支为基线执行） | 已启用 |
| 集成测试 | `make test-integration`（`-tags integration`，依赖 Docker；覆盖率输出到 `.cache/cover-integration`） | 目标已提供 |
| 契约测试 | `make lint-proto`、`make lint-breaking` | 目标已提供，有 proto 后生效 |
| e2e、互通、压测、混沌 | `test` 模块，`-tags e2e`。e2e 由 `make e2e` 运行（需先 `make up` 与 `make seed`） | 已提供 [P1 全栈 CI](../ops/p1-e2e.md)，其余按阶段交付 |
| 测试代码质量 | testcheck（`make lint-test`）与 golangci-lint（`make lint`），`_test.go` 豁免 cyclop、errcheck、funlen、gocognit、gosec、lll、unparam | 已启用 |

开发时可先用 `make test-focus` 跑直接改动包的单测。选取分支与工作区改动的 Go 文件，基线与 `make agent-checks` 相同。只看未提交改动用 `BASE=HEAD`。也可在命令行用 `PACKAGES='pkg/idgen tools/cmd/diffcover'` 代替自动选择，填写仓库根目录下的具体包目录。支持工作区和 tools 自研包，不展开子目录或反向依赖。

该命令带 `-race -shuffle=on -count=1`，仅对本次枚举和测试设置 `GOFLAGS=-trimpath`，忽略本机的筛选、构建标签和输出参数，不写覆盖率。没有选中包、包已删除、改动文件受构建约束排除或任一包无实际通过的用例都会报错。父测试下的子测试全部跳过时，父测试不计为通过用例。集成专属改动按下文运行集成测试。共享库、夹具与配置的影响需另外核对调用方。

开发时可用 `make ci-incremental` 反复验证。仍枚举所有包，保留 `-race`，省去 `-count=1` 和 `-shuffle=on`。Go 按测试程序、参数和能追踪的输入决定是否复用成功结果，命中时输出 `(cached)`。覆盖率由本次 Go 命令写到 `.cache/cover-incremental`，门禁和集成覆盖率合并方式同第 11 节。完整检查使用独立的 `.cache/cover`。

单元测试和第三方 fork 测试都加 `-trimpath`，使不同工作树能复用同一 `GOCACHE` 中的编译结果。堆栈里的源码路径会变成模块路径。集成和端到端测试保留原路径。首次运行可能没有缓存。Go 无法感知所有运行时输入，例如从其他模块直接读取的文件、时间及外部进程状态。修改此类输入、排查竞态或顺序问题时，对受影响的用例禁用缓存复测。全量测试只在[最后一轮](../../AGENTS.md#24-提交与分支)按累计改动执行。

开发时优先用 `make test-integration MODULES='services/data services/rule'`。模块名是相对仓库根目录的路径，重复的只执行一次。`make agent-checks` 根据直接改动提示模块，跨模块的消费者和测试由提交者补充。也可以用 `make test-integration SHARD=1/3` 按模块序号轮流分片。两种选择互斥，只能在 make 命令行指定，环境中残留选项会报错。所有集成测试均带 `-count=1`。

选中的模块[按机器核数并行执行](../design/ci-cache.md#一轮内的模块并行)，输出在模块结束时成段显示。排查相互影响时用 `IT_LANES=1` 逐个执行。用例不能假设独占机器，期望成功的操作不要使用贴近正常耗时的时限。结论依赖相对耗时的模块在 `scripts/integration.py` 中登记为独占执行，目前只有 IAM。

同机全仓集成串行运行，含 `SHARD=1/1` 和选中全部模块的命令。同一工作树的局部验证也要等待正在执行的集成测试。完成独立审查和修改后，需要集成验收的改动先运行无分片的 `make test-integration`，通过后单独运行完整 `make ci`。

## 2. 测试分层

| 层级 | 位置 | build tag | 依赖 | 运行方式 | 触发时机 |
|---|---|---|---|---|---|
| 单元 | 被测包内的 `*_test.go` | 无 | 无外部依赖（mock、fake） | `make test` | 最后一轮（`make ci`） |
| fuzz | 被测包内的 `FuzzXxx` | 无 | 无 | 种子语料随 `make test` 运行，长时运行见第 7 节 | 最后一轮执行种子语料，长时 fuzz 定时运行（CI 规划） |
| 集成 | 包内的 `*_integration_test.go`，跨模块的放 `test/integration` | `integration` | Docker：PostgreSQL、Valkey、NATS、TDengine、SeaweedFS | `make test-integration` | 改动数据访问、`pkg` 基础设施包或消息处理时最后一轮跑全仓，CI 另行执行 |
| 契约 | `api/`（proto 与事件样例） | 无 | buf、api-linter | `make lint-proto`、`make lint-breaking`、`make check-generated` | 改动 proto 时 |
| e2e | `test/e2e` | `e2e` | compose 全栈 + simulator + REST 客户端 | `make e2e`（连接参数由 `deploy/compose/.env` 映射为 `IOT_E2E_*`） | P1 夜间与手动验收，主干合并后自动运行仍在规划中 |
| 互通 | `test/interop` | `e2e` | Leshan、Anjay、GB28181、paho | 按目录运行（第 9 节） | P0 技术验证；P6、P9 验收；协议相关变更 |
| 压测 | `test/load` + `apps/simulator` | `e2e` | compose 全栈或集群 | `make load SCENARIO=<场景名>` | P2、P5 验收；发布前 |
| 混沌 | `test/chaos` | `e2e` | compose 全栈 + toxiproxy | 场景脚本（后续阶段提供） | P5 演练；重大变更前 |
| 安全 | `test/e2e/security` + 扫描工具 | `e2e` | compose 全栈、ZAP | 越权矩阵用例；ZAP（CI 规划） | P1、P4 验收；发布前 |
| 技术验证 | `test/spike` | `spike`（依赖 Docker 或外部对端的用例） | 视验证内容 | `make spike-<名称>`（如 `make spike-tdengine`、`make spike-gb28181`），按目录运行 | P0；结论写入 ADR |

```mermaid
flowchart LR
  DEV["本地开发"] --> UT["按需增量检查和模块分片"]
  UT --> REVIEW["完成必要的独立审查与修改"]
  REVIEW -->|"涉及集成验收"| IT["make test-integration<br/>全仓集成"]
  REVIEW -->|"无需集成验收"| CI["make ci<br/>含单元测试、fuzz 种子与覆盖率门禁"]
  IT --> CI
  CI --> COMMIT["本地提交"]
  COMMIT --> PIPE["CI（GitHub Actions）<br/>单元 · 集成 · 契约 · 变更行覆盖率 · 安全扫描"]
  COMMIT --> NIGHT["全栈 CI<br/>夜间与手动 e2e"]
  PIPE --> STAGE
  NIGHT --> STAGE["阶段验收<br/>互通 · 压测 · 混沌 · 越权矩阵"]
```

## 3. 通用规则

- **TEST-01 必须**：测试代码是正式代码，遵守同样的编码规范与 lint；`_test.go` 只豁免复杂度、行长等少数规则（见 `.golangci.yml`）。
- **TEST-02 必须**：所有测试在 `go test -race -shuffle=on -count=1` 下稳定通过：不依赖执行顺序、墙上时钟、本地时区、语言环境、外部网络和共享的全局状态。模拟依赖不可用时连接 `127.0.0.1:1`，或用 `redistest.Disconnect` 断开 miniredis。关闭 miniredis 会释放端口，已由 forbidigo 禁止。构造时间一律显式指定 `time.UTC`。
- **TEST-03 必须**：发现不稳定（flaky）的测试当天修复；当天无法修复时用 `t.Skip("flaky: <改动记录编号与原因>")` 隔离，并登记到改动记录的「遗留问题」。禁止反复重跑碰运气。
- **TEST-04 必须**：每个缺陷修复都附带能复现该缺陷的回归测试。
- **TEST-05 必须**：单元测试不访问网络和真实的外部依赖；需要真实依赖的测试归入集成测试并加 build tag。
- **TEST-06 必须**：测试辅助代码放在名为 `testutil` 的包中（如 `pkg/testutil`、`services/<svc>/internal/testutil`）；covercheck 不统计 `/testutil/` 路径。
- **TEST-07 推荐**：测试默认与被测代码同包（白盒）；验证公开 API 契约，或需要引用 `mock/` 子包时（见 TEST-19），使用外部测试包 `<pkg>_test`。
- **TEST-08 必须**：用 `t.Context()`、`t.TempDir()`、`t.Setenv()`、`t.Cleanup()` 管理测试资源，不手工清理；测试中启动的 goroutine 必须在测试结束前退出（以 `t.Context()` 被取消作为退出信号）。

## 4. 单元测试

- **TEST-09 必须**：多场景测试用表驱动：用例切片加 `t.Run(tt.name, …)` 子测试。用例名用简短的英文描述（便于 `-run` 过滤），不含 `/`。
- **TEST-10 必须**：子测试可以 `t.Parallel()`，前提是用例之间没有共享的可变状态；使用 `t.Setenv`、`t.Chdir` 的测试不能并行（Go 会直接报错）。Go 1.22 起循环变量按迭代绑定，不要再写 `tt := tt`（copyloopvar 会报告）。
- **TEST-11 禁止**：用 `time.Sleep` 等待异步结果或推进时间。等待异步结果用 eventually（testify 的 `require.Eventually`、`require.EventuallyWithT`，或 `testutil` 中的封装）；推进时间用 `pkg/clock` 的 Fake 时钟；测试 goroutine 与定时器交互的并发代码可以用 `testing/synctest`（Go 1.25 起正式提供），气泡内的 `time.Sleep` 推进的是虚拟时间，不在本条禁止之列。`Eventually` 的条件在另一个协程中运行，其中不得用外层用例的 `require` 或 `Fatal`，否则失败后仍会等到超时。需要断言时用 `EventuallyWithT`，断言传入 `CollectT`，传入外层用例会被当作本轮通过。`make lint-test` 检查条件中的直接调用，辅助函数内的断言由评审确认。
- **TEST-12 必须**：被测代码中依赖当前时间、定时器、随机数、ID 的地方都通过注入获得（`pkg/clock`、`pkg/idgen`），测试中使用确定的实现。定时逻辑优先设计成「由时钟驱动、按需拉取」的形式，避免在内部起定时 goroutine。
- **TEST-13 必须**：断言用 testify：前置条件和致命检查用 `require`，普通检查用 `assert`；结构体比较用 go-cmp 的 `cmp.Diff` 输出差异。protobuf 消息必须用 `protocmp.Transform()` 或 `proto.Equal` 比较，禁止用 `reflect.DeepEqual` 或 `assert.Equal` 直接比较。
- **TEST-14 必须**：断言错误时按语义判断：`errors.Is(err, biz.ErrXxx)`（errorx 按 reason 判等）、`errors.As`、`errorx.IsReasonOf` 或 `errorx.IsCode`（见 [错误码规范](error-codes.md)），禁止比较错误文本。
- **TEST-15 推荐**：复杂输出（序列化结果、生成的 SQL、协议报文）用 golden 文件：放在 `testdata/` 下，用 `-update` 标志重新生成；更新后的 diff 必须人工审查后再提交。
- **TEST-16 必须**：需要随机数据时使用固定种子（如 `rand.New(rand.NewPCG(1, 2))`），失败可复现；`-shuffle=on` 打印的种子用于复现执行顺序问题（`-shuffle=<seed>`）。
- **TEST-17 推荐**：性能敏感路径（编解码、ACL 匹配、规则评估、批量写入的组装）提供基准测试（`for b.Loop()`，Go 1.24 起提供）；性能相关的改动在改动记录中附前后对比数据。

### 4.1 定位测试开销

先从完整检查中选出慢包，再对单个包采样。下面从仓库根目录运行，使用固定乱序种子便于前后比较。输出只留在本次临时目录中，用完清理。

```bash
mkdir -p tmp
dir=$(mktemp -d "$PWD/tmp/profile.XXXXXXXX")
TMPDIR="$dir" go test -race -shuffle=482737 -count=1 -covermode=atomic \
  -o "$dir/pkg.test" -coverprofile="$dir/cover.out" \
  -cpuprofile="$dir/cpu" -memprofile="$dir/mem" ./services/iam/internal/biz
go tool pprof -top -cum "$dir/pkg.test" "$dir/cpu"
go tool pprof -top -cum -alloc_space "$dir/pkg.test" "$dir/mem"
go tool pprof -top -cum -alloc_objects "$dir/pkg.test" "$dir/mem"
```

累计 CPU 采样不含等待，多个核同时工作时会超过实际耗时。沿调用栈区分被测路径和测试准备，用 `-list` 查看具体行。累计分配量和分配次数是采样估算，峰值内存需另测。固定参数对照样本规模、断言、覆盖率和用时，最终再按 TEST-02 复验。

## 5. Mock 与测试替身

- **TEST-18 必须**：mock 用 go.uber.org/mock（mockgen 由 `make tools` 提供）。`//go:generate` 指令写在接口所在的源文件中，生成到同目录下的 `mock/` 子包，文件名为 `mock_<源文件名>.go`；生成代码入库，由 `make generate` 统一生成（make 会把 `.cache/tools/bin` 加入 PATH，直接运行 `go generate` 时需自行加入）。
- **TEST-19 必须**：`mock/` 子包会引用被 mock 的包，因此使用它的测试必须写在外部测试包 `<pkg>_test` 中，否则形成导入循环。
- **TEST-20 必须**：只 mock 自己定义的接口（biz 中的仓储、发布器、外部依赖接口）；不 mock 第三方库的类型（pgx、GORM、`database/sql`、nats.go、go-redis），这些由集成测试覆盖。data 层需要单元测试覆盖错误翻译等分支时，用 `pkg/db/dbtest` 的脚本化假驱动配合 `db.FromSQLDB` 构造 `*db.DB`；假驱动只验证发出的语句与参数，SQL 本身的正确性仍由集成测试保证（PG-75）。不使用 go-sqlmock（已停止维护）。
- **TEST-21 必须**：biz 的单元测试 mock 仓储与外部依赖接口，使用真实的领域对象；service 层测试重点验证 DTO 映射、参数校验与错误转换。
- **TEST-22 推荐**：简单接口优先手写 fake（如内存实现的仓储、记录调用的发布器），可读性比 mock 好；只在需要校验调用次数、顺序或参数时使用 mock。
- **TEST-23 必须**：mock 期望只约束与当前用例相关的参数，无关参数用 `gomock.Any()`，避免测试与实现细节过度耦合。

```go
// 文件：services/device/internal/biz/device.go
//go:generate mockgen -source=device.go -destination=mock/mock_device.go -package=mock

// DeviceRepo 设备仓储，由 data 层实现。
type DeviceRepo interface {
    Get(ctx context.Context, tenantID, id uuid.UUID) (*Device, error)
    Update(ctx context.Context, d *Device) error
}
```

## 6. 集成测试

- **TEST-24 必须**：文件首行为 `//go:build integration`，文件名以 `_integration_test.go` 结尾。用 `make test-integration` 运行，每个选中的模块执行一次 `go test -p=N -race -count=1 -tags integration -covermode=atomic -coverpkg=./...`，再接本模块的包清单。调度器按并行通道分配包并行度 N，`IT_LANES=1` 时逐个执行模块。结果写到 `.cache/cover-integration/<模块目录>.out`，供变更行覆盖率合并，见 TEST-57。
  - 单元测试仍执行全部普通用例。集成入口按包比较两种构建下的 Go 测试程序及传递依赖。只有选用的源文件、内嵌文件、编译依赖相同，测试程序不依赖本模块其他包，且本轮输入与[已核对的清单](../../scripts/integration-verified.txt)一致时，才把重复包交给单测执行。命令打印这些包的目录。
  - 保留混合测试包、提供跨包覆盖的包和没有测试的包。`test`、`services/script`、`services/push` 和 `sdk/device-go` 实测有覆盖路径差异，保留全模块执行。保留使用外部样例的 `conf` 包和含 `testdata` 的包，包括 Go 自动读取的 fuzz 语料。自定义 `GOFLAGS`、包导入路径重名或不能判定重复时保留原执行。枚举报错时终止。运行集成测试后仍须单独执行完整单测和覆盖率门禁。
  - 清单按包记录工具链、构建平台、工作区模块声明与校验和，以及程序及其依赖实际选用的工作区文件摘要。改动后不匹配的包自动恢复集成执行，开发时无需维护清单。需要恢复去重时执行 `make compare-integration`，它只重跑候选包，逐项核对两种构建下的包、用例和子用例名称与次数、覆盖率语句块及命中位置。跳过、失败或结果不一致时不输出清单。验证不同次序和负载下结果稳定后，随改动记录评审清单差异。依赖外部状态或存在时序差异的包保留原执行。
- **TEST-25 必须**：真实依赖用 testcontainers-go 启动，镜像版本与生产一致：PostgreSQL 17、Valkey 8、NATS 2.15、`tdengine/tsdb:3.4.3.9`、SeaweedFS。镜像 tag 集中定义在 `testutil` 中，禁止使用 `latest`。
- **TEST-26 必须**：每个测试包用 `TestMain` 启动一次容器并复用；每个测试使用独立的命名空间：PostgreSQL 独立 database、TDengine 独立库、NATS 独立的 stream 名与 subject 前缀、Valkey 独立的 key 前缀；用 `t.Cleanup` 清理。
  - PostgreSQL 用 `StartPostgres`，数据在内存盘。只有验证持久化提交的用例使用 `StartDurablePostgres`。测试库大量写磁盘会使整机启停容器排队。
  - 直接连接测试实例时把 `app.shutdown.drain_delay` 设为 0。摘流等待默认 5 秒，每次停止服务都会重复，它由 `pkg/app` 单独验证。
- **TEST-27 必须**：PostgreSQL 相关的集成测试覆盖：全部迁移能在空库上执行成功；注释完整性检查（[PostgreSQL 规范](database-postgresql.md) 12.3 节的查询结果为空）；每张租户表的 RLS 隔离（PG-29）；仓储的增删改查，以及乐观锁冲突、唯一约束冲突到领域错误的翻译。
- **TEST-28 必须**：消息相关的集成测试覆盖：重复发布被去重、重复投递时消费端幂等、永久错误转入 DLQ、优雅 drain 不丢消息（[NATS 消息规范](messaging-nats.md)）。
- **TEST-29 必须**：TDengine 相关的集成测试覆盖：STMT2 批量写入与自动建子表、加列后继续写入、`(ts, mid)` 覆盖写的幂等、查询三要素的强制（[TDengine 规范](database-tdengine.md)）。
- **TEST-30 必须**：等待容器就绪用 testcontainers 的等待策略（端口、日志、HTTP 探针），等待异步结果用 eventually，禁止 sleep。NATS 镜像不含 shell，只等端口会早于服务监听，必须加 `testutil.NATSReady()`。`make lint-test` 检查以 `NATSImage` 调用的 `Run`。
- **TEST-31 推荐**：单个模块的集成测试总时长控制在 5 分钟以内，超出时拆分或并行化。

## 7. Fuzz 测试

- **TEST-32 必须**：以下解析类代码必须有 fuzz 测试：设备协议报文（类 Alink JSON）、Topic 解析与 ACL 匹配、物模型（TSL）解析与校验、检索 DSL、拆包器（分隔符、定长、长度字段）、LwM2M 编解码（TLV、SenML）、GB28181 报文（SIP、SDP、XML）。
- **TEST-33 必须**：fuzz 目标断言不变式，而不只是「不 panic」：非法输入返回错误；合法输入「编码 → 解码」往返一致；输入大小与资源消耗有上界（超大输入快速拒绝）。
- **TEST-34 必须**：种子语料用 `f.Add` 提供典型输入与边界输入。`go test -fuzz` 发现的失败输入会写入 `testdata/fuzz/FuzzXxx/`，必须连同修复一起提交，作为回归用例（之后随 `make test` 自动运行）。
- **TEST-35 推荐**：长时 fuzz 在模块目录内单独运行（`go test -fuzz` 一次只能针对一个包的一个目标）；CI 规划为每晚对每个目标运行 5 分钟以上。

```bash
# 在 protocol 模块内对 topic 包的 FuzzParseTopic 运行 5 分钟
cd protocol && go test -run='^$' -fuzz='^FuzzParseTopic$' -fuzztime=5m ./topic
```

## 8. 契约测试

- **TEST-36 必须**：proto 契约由 `make lint-proto`（buf lint、buf format、api-linter）、`make lint-breaking`（buf breaking，对比 main 分支）与 `make check-generated`（生成代码漂移检查）守护。规则见 [API 设计规范](api-design.md)。
- **TEST-37 必须**：每种事件类型（ce-type）在 `api/testdata/events/` 下保存二进制样例消息，由 api 模块中的测试逐个解码；新版本代码必须能解码全部历史样例，作为事件契约的兼容性测试（[NATS 消息规范](messaging-nats.md) MQ-68）。
- **TEST-38 必须**：跨服务的 gRPC 调用以 proto 为唯一契约；调用方测试使用生成的客户端接口加 mock，或进程内 gRPC 服务端（bufconn），不手写伪造的请求结构。

## 9. e2e、互通、压测与混沌

- **TEST-39 必须**：e2e 放在 `test/e2e`，文件首行为 `//go:build e2e`，针对 compose 全栈运行（`make up`），用 `sdk/device-go`（测试进程内的单台设备）或 `apps/simulator`（多设备）模拟设备、用 REST 客户端调用北向 API；连接参数从 `IOT_E2E_` 前缀的环境变量读取。
- **TEST-40 必须**：e2e 每次运行都创建独立的租户（名称带运行 ID），结束时通过租户注销 saga 清理（同时验证 saga）；用例之间不共享可变数据。
- **TEST-41 必须**：e2e 主线覆盖设计文档 §11 的 8 个场景：建租户、产品 / 物模型、设备；模拟器以四种认证方式和子设备上线并上报（P2 为一机一密与 X.509，动态注册、JITP 与子设备随 P4）；历史、聚合、状态窗口、最新值、事件查询与按 mid 的全链路排查；实时推送、属性设置、同步调用；离线补发、场景告警、通知送达；Job 与 OTA；断网补传；LwM2M、GB28181、边缘互通。
- **TEST-42 必须**：互通测试放在 `test/interop`，覆盖 Leshan、Anjay（LwM2M）、GB28181、paho（MQTT 3.1.1 / 5.0），对端用容器启动。
- **TEST-43 必须**：压测放在 `test/load`，由 `apps/simulator` 产生负载。本机基线：10 万连接 + 1 万 msg/s 持续 30 分钟，处理延迟 P99 小于 1 秒，零丢失（WSL2 用多个 loopback 源地址突破单地址的端口限制）；集群方案（100 万连接、10 万 msg/s）见 `docs/ops/load-test.md`（后续编写）。零丢失的判定方法：按「设备 × 时间窗口」核对发送计数与落库计数，并抽样按时间戳核对属性与事件、确认样本没有异常追踪。判定由 `simulator verify` 执行，场景、窗口口径与运行有效性条件见 [device-sdk 设计](../design/device-sdk.md) 第 6.11～6.13、15.2 节；运行无效（退出码 4）时不得作为通过的依据。作为零丢失验收依据的基线运行使用三节点 NATS、UPLINK 三副本（ADR-0020 约定 7）。
- **TEST-44 必须**：混沌测试放在 `test/chaos`：用 toxiproxy 注入延迟与网络分区；分别 kill connector、processor、NATS 单节点、TDengine 单个 dnode、Valkey 主节点；验证至少一次语义成立、没有幽灵在线、能够自动恢复，结果写入演练报告。
- **TEST-45 必须**：P0 技术验证代码放在 `test/spike`，结论以新的 ADR 记录。
- **TEST-46 推荐**：interop、load、chaos 用例较重，只按目录运行，不要在 `test` 模块根目录对 `./...` 加 `-tags e2e` 一次性全部运行；这类用例在环境变量 `IOT_TEST_SUITE` 未包含对应名称时跳过。
- **TEST-47 必须**：当前只允许 `integration`、`e2e`、`spike` 三个 build tag（`spike` 由 [0015](../0015-spike-lwm2m-leshan.md) 引入，仅用于 `test/spike` 中依赖 Docker 或外部对端的技术验证用例，由对应的 make 目标运行，如 `make spike-tdengine`（见改动记录 0008）、`make spike-gb28181`（见改动记录 0016）；同目录不依赖外部环境的单元测试不加 tag，随 `make test` 运行）。新增 tag 前须同步修改 `.golangci.yml` 的 `run.build-tags`（否则这些文件不受 lint 检查），并写改动记录。

```bash
# 在 test 模块内按目录运行（compose 全栈已启动）
cd test && go test -race -count=1 -tags e2e ./e2e/...
cd test && IOT_TEST_SUITE=interop go test -count=1 -tags e2e ./interop/...
```

## 10. 安全测试

- **TEST-48 必须**：越权矩阵：按 proto 中声明的权限码（`{模块}:{资源}:{动作}`）× 角色 × 租户生成用例；缺少权限时断言返回 `PERMISSION_DENIED`，访问其他租户的对象时断言返回 `NOT_FOUND`（防止枚举，见 [错误码规范](error-codes.md)），任何情况下都不得返回其他租户的数据。
- **TEST-49 必须**：租户隔离的兜底测试：在集成测试中故意省略应用层的 `tenant_id` 条件，验证 RLS 仍然阻止跨租户读写（PG-29）。
- **TEST-50 必须**：`pkg/egress` 的 SSRF 防护测试覆盖内网与保留地址、DNS rebinding、重定向到内网、非 HTTP 协议；script-runner 的沙箱测试覆盖死循环超时中断、内存耗尽、超大输入、被禁用的内建函数；租户间资源隔离按 [P2 数据面共享契约](../design/data-plane.md) §12.7 的判定标准验收（SEC-131）。
- **TEST-51 推荐**：用 ZAP 对 apigw 的 OpenAPI 做基线扫描与 API 扫描（CI 规划）；高危发现按 [安全规范](security.md) 处理。

## 11. 覆盖率门禁

- **TEST-52 必须**：覆盖率门禁与 Makefile 保持一致：
  - `make test` 一次运行工作区全部模块的单元测试，覆盖率输出到 `.cache/cover/workspace.out`；`sdk/*` 按整个模块统计覆盖率（`-coverpkg=./...`），逐模块单独运行，输出到 `.cache/cover/<模块目录>.out`（目录中的 `/` 替换为 `_`，如 `sdk_device-go.out`）；同时运行 tools 模块中自研工具的测试，覆盖率输出到 `.cache/cover/tools.out`（不受 covercheck 规则约束，只参与变更行覆盖率）；
  - `make cover-check` 用 covercheck 校验：`pkg/` ≥ 80%、`protocol/` ≥ 80%、`sdk/` ≥ 80%；`services/*/internal/biz/` 与 `apps/*/internal/biz/` 按服务 / 应用分组，每组各自 ≥ 70%；
  - `make cover-diff BASE=<基线>` 用 diffcover 校验变更行覆盖率 ≥ 80%（`COVER_DIFF_MIN`），见 TEST-57。
- **TEST-53 必须**：生成代码与测试辅助代码不计入统计：`*.pb.go`、`*.pb.gw.go`、`*.sql.go`、`mock_` 开头的文件，以及 `/gen/`、`/testutil/` 路径下的文件。
- **TEST-54 必须**：covercheck 先合并全部模块的覆盖率文件，再按规则统计。规则前缀中的 `*` 匹配一个路径段并按匹配结果分组，例如 `services/*/internal/biz/` 会对每个服务分别输出一行并分别判定，一个服务的高覆盖率不能掩盖另一个服务；`pkg/` 这类不含 `*` 的规则合并统计。查看单个包的明细用 `go tool cover -func`。
- **TEST-55 禁止**：下调 `COVER_PKG_MIN`、`COVER_BIZ_MIN`、`COVER_DIFF_MIN`；确需调整时写改动记录说明理由并经评审。
- **TEST-56 禁止**：为凑覆盖率编写没有断言的测试。覆盖率是底线，不是目标。
- **TEST-57 必须**：变更行覆盖率 ≥ 80%，由 `tools/cmd/diffcover` 计算：
  - 变更行：相对 `BASE` 与 `HEAD` 的 merge-base 新增或修改的行（`git diff -U0`，含工作区未提交的改动），未跟踪的 Go 文件按整文件新增计算；本地默认 `BASE=main`，CI 对 PR 使用 `origin/<目标分支>`；
  - 统计范围：只统计非测试、非生成的 Go 文件，排除 `_test.go`、`testdata/`、`testutil/`，以及带 `// Code generated ... DO NOT EDIT.` 文件头的生成代码（含 mockgen、protoc 的产物）；
  - 判定：变更行落在任一已执行的语句块内为已覆盖，只落在未执行的语句块内为未覆盖，不在任何语句块行范围内的行（函数签名、块外的注释与空行、类型与变量声明）不计入，语句块范围内的注释行随语句块统计；没有可统计的变更语句时直接通过；
  - 覆盖率来源：合并 `.cache/cover`（`make test`）与 `.cache/cover-integration`（`make test-integration`，存在时）两个目录，同一语句块任一来源执行过即为已覆盖。Go 1.22 起，没有测试的包也会以执行次数 0 写入覆盖率文件，因此**只由集成测试覆盖的代码（data 层仓储、消息消费者等）不会被豁免**：本地改动这类代码时，先执行 `make test-integration` 再执行 `make cover-diff`（否则这些行计为未覆盖）；CI 的 cover-diff job 总是合并两份覆盖率。集成测试的 `-coverpkg=./...` 只统计本模块，`test/integration` 中跨模块的测试不计入被测模块的覆盖率；
  - 每轮集成执行测试前清理旧结果，所选模块全部通过后才发布到 `.cache/cover-integration`。一次选多个模块会保留这一批的覆盖率，分多次运行只保留最后一批。使用 `COVER_IT_DIR` 时给集成和门禁指定同一个专用目录，只放生成的 `*.out` 和配套的 `*.out.sha256`，不得与完整或增量单测的目录重叠。开发分片不能代替提交前的全仓验收；
  - `make cover-diff` 核验[集成覆盖率来源](../design/ci-cache.md#集成覆盖率的交接)。本地源码不符或整批旧结果没有摘要时给出提示，只按单测判定。需要集成覆盖率时重新运行 `make test-integration`。文件和摘要不成对或校验失败会阻断门禁。GitHub Actions 汇总同一提交的三个作业，必须包含全部工作区模块且与源码一致。单元覆盖率仍需先用当前源码执行 `make test` 生成；
  - 有变更但不在任何覆盖率文件中的文件（例如所在模块未参与测试、被构建约束排除）会单独列出、不计入分母，评审时逐一确认；
  - CI 中把报告追加到 GitHub Step Summary（`SUMMARY=$GITHUB_STEP_SUMMARY`），按文件列出未覆盖的行号。

```bash
make test          # 单元测试，生成 .cache/cover/*.out
make cover-check   # 覆盖率门禁
go tool cover -func=.cache/cover/workspace.out | grep /services/device/   # 单个模块各函数的覆盖率
go tool cover -html=.cache/cover/workspace.out                            # 在浏览器中查看未覆盖的代码
```

## 12. 示例

### 12.1 表驱动 + mock + Fake 时钟

```go
package biz_test

import (
    "errors"
    "testing"
    "time"

    "github.com/google/uuid"
    "github.com/stretchr/testify/require"
    "go.uber.org/mock/gomock"

    "github.com/linxin2429/Starling/pkg/clock"
    "github.com/linxin2429/Starling/services/device/internal/biz"
    bizmock "github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

func TestDeviceUsecase_Disable(t *testing.T) {
    t.Parallel()

    now := time.Date(2026, 11, 7, 8, 0, 0, 0, time.UTC)
    tenantID := uuid.MustParse("0190f3c2-5b7e-7cc2-a1f4-d5e6f7a8b9c0")
    deviceID := uuid.MustParse("0190f3c2-6c8f-7d01-b2a3-c4d5e6f7a8b9")

    tests := []struct {
        name       string
        current    *biz.Device
        getErr     error
        wantUpdate bool
        wantErr    func(error) bool // nil 表示期望成功
    }{
        {
            name:       "disable online device",
            current:    &biz.Device{ID: deviceID, TenantID: tenantID, Status: biz.StatusOnline},
            wantUpdate: true,
        },
        {
            name:    "already disabled is idempotent",
            current: &biz.Device{ID: deviceID, TenantID: tenantID, Status: biz.StatusDisabled},
        },
        {
            name:    "device not found",
            getErr:  biz.ErrDeviceNotFound,
            wantErr: func(err error) bool { return errors.Is(err, biz.ErrDeviceNotFound) },
        },
    }
    for _, tt := range tests {
        t.Run(tt.name, func(t *testing.T) {
            t.Parallel()

            ctrl := gomock.NewController(t)
            repo := bizmock.NewMockDeviceRepo(ctrl)
            repo.EXPECT().Get(gomock.Any(), tenantID, deviceID).Return(tt.current, tt.getErr)
            if tt.wantUpdate {
                repo.EXPECT().Update(gomock.Any(), gomock.Any()).Return(nil)
            }
            uc := biz.NewDeviceUsecase(repo, clock.NewFake(now))

            err := uc.Disable(t.Context(), tenantID, deviceID)

            if tt.wantErr != nil {
                require.True(t, tt.wantErr(err), "unexpected error: %v", err)
                return
            }
            require.NoError(t, err)
        })
    }
}
```

### 12.2 等待异步结果与推进时间

```go
// 反例：固定 sleep，慢机器上偶发失败，快机器上白白等待
time.Sleep(2 * time.Second)
require.Equal(t, 3, sender.Count())

// 正例：在超时时间内轮询条件
require.Eventually(t, func() bool { return sender.Count() == 3 },
    5*time.Second, 20*time.Millisecond, "3 条通知应在 5 秒内送达")

// 正例：需要对多个字段给出明确的失败信息时用 EventuallyWithT
require.EventuallyWithT(t, func(c *assert.CollectT) {
    got := sender.Last()
    assert.Equal(c, "sms", got.Channel)
    assert.Equal(c, tenantID, got.TenantID)
}, 5*time.Second, 20*time.Millisecond)
```

```go
// 可测试的设计：防抖由时钟驱动、按需拉取，内部不起定时 goroutine
func TestOfflineDebouncer_Expired(t *testing.T) {
    clk := clock.NewFake(time.Date(2026, 11, 7, 8, 0, 0, 0, time.UTC))
    deb := biz.NewOfflineDebouncer(clk, 5*time.Second)
    id := uuid.MustParse("0190f3c2-6c8f-7d01-b2a3-c4d5e6f7a8b9")

    deb.Disconnected(id)
    clk.Advance(4 * time.Second)
    require.Empty(t, deb.Expired()) // 还没到防抖时间

    clk.Advance(time.Second)
    require.Equal(t, []uuid.UUID{id}, deb.Expired()) // 推进虚拟时间即可，无需 sleep
}
```

```go
// 测试内部使用定时器的重试逻辑：synctest 气泡内时间是虚拟的，10 秒瞬间走完，结果确定
func TestRetry_StopsAtDeadline(t *testing.T) {
    synctest.Test(t, func(t *testing.T) {
        ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
        defer cancel()

        calls := 0
        backoff := retry.Exponential(time.Second, 4*time.Second) // 1s、2s、4s、4s……
        err := retry.Do(ctx, backoff, func(context.Context) error {
            calls++
            return errTransient
        })

        require.ErrorIs(t, err, context.DeadlineExceeded)
        require.Equal(t, 4, calls) // 在 0s、1s、3s、7s 各调用一次；下一次在 11s，已超过截止时间
    })
}
```

### 12.3 集成测试

```go
//go:build integration

package data_test

import (
    "testing"

    "github.com/stretchr/testify/require"

    "github.com/linxin2429/Starling/services/device/internal/biz"
    "github.com/linxin2429/Starling/services/device/internal/data"
    "github.com/linxin2429/Starling/services/device/internal/testutil"
)

// TestMain 为整个包启动一次 PostgreSQL 容器（testutil 封装 testcontainers-go，镜像为 postgres:17）。
func TestMain(m *testing.M) {
    stop := testutil.StartPostgres()
    defer stop()
    m.Run()
}

func TestDeviceRepo_TenantIsolation(t *testing.T) {
    db := testutil.NewDatabase(t) // 独立 database，已执行全部迁移，t.Cleanup 时删除
    repo := data.NewDeviceRepo(db.AppPool(), testutil.FixedClock())

    ctxA := testutil.WithTenant(t.Context(), testutil.TenantA)
    ctxB := testutil.WithTenant(t.Context(), testutil.TenantB)

    dev := testutil.NewDevice(testutil.TenantA)
    require.NoError(t, repo.Create(ctxA, dev))

    _, err := repo.Get(ctxB, testutil.TenantB, dev.ID)
    require.ErrorIs(t, err, biz.ErrDeviceNotFound, "租户 B 不应看到租户 A 的设备")

    // 绕过 pkg/db 直接执行：没有设置 app.tenant_id，RLS 策略报错（fail closed）
    err = db.AppPool().Gorm().WithContext(t.Context()).Exec("SELECT id FROM device LIMIT 1").Error
    require.Error(t, err)
}
```

### 12.4 Fuzz

```go
func FuzzParseTopic(f *testing.F) {
    for _, seed := range []string{
        "/sys/a1B2c3D4e5F/dev-01/thing/property/post",
        "/sys/a1B2c3D4e5F/dev-01/thing/event/overheat/post",
        "/ota/device/inform/a1B2c3D4e5F/dev-01",
        "/sys//thing/property/post",
        "",
    } {
        f.Add(seed)
    }
    f.Fuzz(func(t *testing.T, raw string) {
        tp, err := topic.Parse(raw)
        if err != nil {
            return // 非法输入只需返回错误，不得 panic
        }
        // 不变式：合法 Topic 格式化后再解析，结果不变
        again, err := topic.Parse(tp.String())
        require.NoError(t, err)
        require.Equal(t, tp, again)
    })
}
```

## 13. 评审速查

| 检查点 | 规则 |
|---|---|
| 测试在 `-race -shuffle=on` 下稳定，没有 sleep、墙上时钟和外部网络 | TEST-02、TEST-05、TEST-11 |
| 缺陷修复带回归测试 | TEST-04 |
| 表驱动、子测试命名、并行使用正确 | TEST-09、TEST-10 |
| 时间、随机数、ID 都可注入，测试中确定 | TEST-12、TEST-16 |
| 断言按语义判断，proto 用 `protocmp` 比较 | TEST-13、TEST-14 |
| mock 只针对自己的接口，生成位置与命名正确 | TEST-18 至 TEST-23 |
| data 层有集成测试：迁移、注释、RLS、错误翻译 | TEST-24 至 TEST-27 |
| 解析类代码有 fuzz，发现的失败输入已入库 | TEST-32 至 TEST-34 |
| 契约变更通过 buf breaking，事件历史样例可解码 | TEST-36、TEST-37 |
| e2e 使用独立租户并清理 | TEST-39、TEST-40 |
| 只使用 `integration`、`e2e`、`spike` 三个 build tag | TEST-47 |
| 覆盖率达标，阈值没有被下调，没有空断言测试 | TEST-52 至 TEST-56 |
