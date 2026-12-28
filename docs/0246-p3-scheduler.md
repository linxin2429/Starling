# 0246 计划时刻与定时器核对

| 项目 | 内容 |
|---|---|
| 编号 | 0246 |
| 日期 | 2026-12-27 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [P3 需求追溯](design/p3.md#4-需求追溯)、[领域设计](design/p3-scheduler.md)、[契约](0244-p3-contracts.md)、ADR-0049～0053 |

## 一、计划

### 1.1 背景与目标

以 4f507cd 合入的 P2 为基线，按 P3 需求追溯交付按版本管理一次性定时器与带时区的 cron、发生流水和漏点恢复。以可核查的持久事实区分已完成、待处理和结果未知。

### 1.2 范围

- 做：按版本管理一次性定时器与带时区的 cron、发生流水和漏点恢复，配套单测、集成验证与说明。
- 不做：压测、生产放量、未经授权的外部投递及后续阶段功能。

### 1.3 方案要点

按[领域设计](design/p3-scheduler.md)与[共享契约](design/p3-contracts.md)落实scheduler的职责。沿用现有分层、按租户授权和可恢复处理机制，校验缺证、重投和跨租户边界。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | scheduler |
| API / proto | 依照 0244 的版本化协议 |
| 数据库 / 迁移 | 定时器与计划发生流水、TIMERS，涉及迁移时只前滚 |
| 事件契约 | 采用 P3 共享契约及权限约束 |
| 配置 / 部署 | 随 P3 部署统一核对所需依赖和角色 |

### 1.5 风险与回滚

重点检查定时器与计划发生流水、TIMERS的兼容与隔离。异常时关闭相关入口和新派发，保留历史证据，核对已交付工作后按运行手册回退。

### 1.6 验证方式

按[阶段验收](design/p3-acceptance.md)核对按版本管理一次性定时器与带时区的 cron、发生流水和漏点恢复，执行相关测试、静态检查及 make ci，记录环境限制与未验项。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/cronexpr/{README.md,calendar_test.go,parse.go,search.go,zone.go,tzdb/2026c.gz.b64}`、本记录 | 固定 IANA 2026c 的日历、时区和搜索边界，验证夏令时缺口与重复时刻 |
| 新增 | `services/scheduler/internal/biz/{cron*,timer_proof}.go`、`internal/service/cron{,_test}.go` | 修订、登记方、请求幂等、代次确认、待发快照、巡检与查询 |
| 新增 | `services/scheduler/internal/data/cron*.go`、`internal/data/migrations/{20261227051126_create_cron.sql,cron.go}`、`server/{cron,upgrade}_integration_test.go` | 发生流水、事务、分区、主库读写、冲突接管、升级和恢复测试 |
| 修改 | `services/scheduler/cmd/scheduler/main.go`、`conf/conf{,_test}.go`、`go.mod`、`server/{migrate,register_api,server,server_integration_test}.go`、`configs/scheduler.yaml`、`docs/design/p3-scheduler.md` | 启动配置、授权、巡检任务、维护入口、查询计划与测试说明 |
| 修改 | `services/scheduler/internal/biz/{balance,balance_test,doc,errors,register,timer}.go`、`internal/service/internal{,_test}.go` | 分片和时钟保护，新旧定时器的相同代次约束 |
| 修改 | `services/scheduler/internal/data/{auditor,lease,metrics,metrics_test,timer,timer_event,timer_integration_test}.go`、`migrations/migrations{,_test}.go` | 租约、指标、定时器审计与迁移边界 |
| 删除 | 无 | 保留原有一次性定时器及迁移 |

### 2.2 与计划的偏差

时区来自 Go 1.27.5 所附 IANA 2026c 数据（公有领域），固定为可校验的文本资源。复用 `pkg/ratelimit` 引入仓库已有的间接依赖 `golang.org/x/time v0.16.0`（BSD-3-Clause），用于本地管理操作限流。部署中的系统巡检定义需要提高 `cron.system_checks_revision` 才可变更，避免旧实例覆盖新定义。

### 2.3 验证结果

- 在 `pkg` 与 `services/scheduler` 下分别执行 `go test -race -cover ./cronexpr/...` 及带覆盖率的 `go test -race -count=1 -shuffle=on ./...`。日历覆盖率 94.9%，业务层 95.8%。分别用 `go test -run='^$' -parallel=1 -fuzz='^FuzzParse$' -fuzztime=5m ./cronexpr`、同参数的 `FuzzCronCursor`（`./internal/biz`）检验解析与游标，均通过。
- `cd services/scheduler && go test -race -count=1 -shuffle=on -tags integration -covermode=atomic -coverpkg=./... ./...` 通过。模块合并覆盖率 94.8%。PG、NATS、Valkey 实例核对过 P2 迁移、分区维护、租户隔离、跨月确认、流满、发送确认后撤权、双副本接管、漏点和停用。缺分区原返回参数错误，修正为不可用，补分区后同请求成功。
- 初次分批验证时部署配置尚未纳入，`conf.TestConfiguration` 检出新签发方缺失。将调度器调用者及权限、巡检开关与其服务一同核验。流满用例原先改动了契约数量上限，启动校验如期拒绝。改为限制到实际已用字节数后，真实满流下的接管通过。
- 补测首查跨 UTC 日界、持锁后墙钟跳变、同租户前排任务忙锁及巡检租约换代。查询在同一快照核验前缀，时钟偏差过大时保留待办，忙锁不再占用实际处理名额。巡检代次倒退告警并重试，内置计划安装失败不阻塞巡检。
- 全仓初次复验时，原有 `TestConsumerMaxDeliveriesAdvisory` 在统计前读到零值，`TestNewFailsOnPortConflict` 回收的地址被占用。分别用 `go test -race -count=5 -run ^TestConsumerMaxDeliveriesAdvisory$ ./mq` 和 `go test -race -count=10 -run ^TestNewFailsOnPortConflict$ ./obsdemo` 独立复验通过。保留原门禁重新全量验证。
- `GOWORK=off go mod tidy -diff`、`GOWORK=off go build ./...`、`golangci-lint run --allow-parallel-runners ./...`、`make ci BASE=main` 均通过。

### 2.4 遗留问题与后续事项

四个使用方随各自服务接入并分别验证。容量与调度迟延压测暂缓。更新时区库时需明确更改版本与摘要并复测跨时区边界。
