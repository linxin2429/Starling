# 0286 P4 DP-1 数据面事件与上行计划格式 2

| 项目 | 内容 |
|---|---|
| 编号 | 0286 |
| 日期 | 2026-12-28 |
| 阶段 | P4 批次 1 |
| 状态 | 已完成 |
| 关联 | [DP-1](design/p4-dataplane.md)、[共享契约](design/p4-contracts.md)、[实施顺序](design/p4.md) |

## 一、计划

### 1.1 背景与目标

统一设备请求、日志和归档的编码，保持原有来源证明可读取。

### 1.2 范围

- 做：proto 与共享库：四种事件类型与载荷、计划格式 2 字段、`RenderUplink`、三个日志查询方法与 `MessageReplayTaskService` 的声明（供 IAM 的 IA-01 汇总权限目录）、`pkg/mq` 常量与 `ParseEventSubject`；同步 messaging-nats.md 的类型清单、ce-type 与 `ota-progress` 登记。
- 不做：后续批次的业务处理、数据库迁移和上线切换。

### 1.3 方案要点

以 P4 共享契约和专题中的 DP-1 为准。保留旧字段号，补充边界校验与兼容样例，集中核对生成结果及第 9 版权限目录。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | processor、data、command、ota |
| API / proto | 增量声明，保持已发布接口兼容 |
| 数据库 / 迁移 | 无迁移 |
| 事件契约 | 四类 DeviceEvent、上行计划与用量消息 |
| 配置 / 部署 | 无新增部署单元或开关 |

### 1.5 风险与回滚

事件解析错位可能导致跨租户误判，按尾部取身份并拒绝非法主题。在使用方启用前可回退本项变更，启用后先停用相关功能并保留已发布契约。

### 1.6 验证方式

`buf breaking` 通过；契约样例测试覆盖四种消息；解析函数 fuzz 通过。集成后执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0286-p4-dataplane-contracts.md` | 本次改动记录 |
| 新增 | `api/proto/iot/{common/v1/usage,event/v1/device_operations,processor/v1/internal_service,data/v1/message_replay_task_service}.proto` | 批量用量、四类事件载荷、内部重算与用户重算任务接口，含授权、审计和字段约束 |
| 新增 | `api/gen/go/iot/` 与 `api/gen/openapi/iot/` 上述四份协议对应的 Go、gRPC、HTTP 转码和 OpenAPI 生成文件 | RenderUplink 只提供内部 gRPC 方法 |
| 新增 | `api/p4_dataplane_{contract,events}_test.go`、`api/testdata/events/` 中请求、日志、任务尝试归档、模块归档及重算步骤和进度的六份 `.binpb` | 固定字段号、授权边界和二进制样例，验证 P3 读者保留未知载荷 |
| 新增 | `pkg/mq/{event_subject,p4_events}_test.go`、`services/data/internal/service/p4_contract_test.go` | 六段及七段主题、fuzz、事件与格式 2 校验、日志过滤、重算与批量用量边界 |
| 修改 | `api/proto/iot/{event/v1/device_event,event/v1/processing_plan,data/v1/device_log_service,data/v1/errors}.proto`、对应的 `api/gen/go/iot/`、`api/gen/openapi/iot/` 生成文件、`docs/api/error-codes.md` | 追加枚举 8～11、载荷 27～30、计划身份表和下标、三类日志查询与重算错误 52～55 |
| 修改 | `api/events_sample_test.go`、`pkg/mq/{event,subject,p3_events_test}.go` | 登记样例与 ce-type，统一校验分区、类型及尾部租户和产品 ID，复用样例读取与验证 |
| 修改 | `services/data/internal/{biz/errors,service/errors,service/errors_test}.go` | 重算错误与中英文文案、枚举对应关系 |
| 修改 | `services/data/internal/{data/dlq/replay,data/dlq/replay_test,service/ingest_progress,service/ingest_evidence_test}.go` | 缺口定界和死信重放共用主题解析器。仅产品损坏且租户可核实时，按该租户记缺口。重放始终要求完整地址 |
| 修改 | `services/data/server/register_query_test.go`、`services/apigw/server/backends_test.go` | 核对现有服务增加的三个方法和对应路由数量 |
| 修改 | `docs/standards/messaging-nats.md` | 更新请求与归档、消息标识、任务主题及 OTA 消费登记 |
| 删除 | 无 | 保留旧字段、旧计划格式和既有消息类型 |

### 2.2 与计划的偏差

- 开工时按顺序预留 0271～0285。主干在实施期间新增了 [0271](0271-fix-ci-utc-and-compose.md)，合入该基线后仅将本条未发布的记录改用下一个空号 0286，其他记录不变。
- 按[共享契约第 10 节](design/p4-contracts.md#10-上线顺序与开关)统一发布。下列验证覆盖本任务的完整契约。清单中的消息、内部方法及相关测试先独立提交，北向 RPC 声明、对应的转码生成物和路由断言随 [0285](0285-p4-iam-contracts-and-catalog.md) 与第 9 版权限目录一并合入。
- 依照 [P4 分工](design/p4.md) 由本项先提供[配额设计](design/p4-quota.md)第 12.4 节的共享用量消息，供配额和 OTA 等服务复用。权限目录由 IA-01 汇总。
- 增加重算步骤和任务状态样例，补验服务注册数量和旧版动态读者的往返兼容性。旧服务注册表按 proto 自动增加三条日志查询路由。
- 本项落实既有 ADR-0056、ADR-0057，未变更架构决策，未引入新依赖。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 在 `e1bc224a`、`aa87f851` 两个基线上均通过，本批累计变更行覆盖率为 99.75%。
- 增补 `EventGapScope` 与格式 2 的设备 ID 去重后，复跑 `make proto`、`make -j2 lint-proto lint-breaking BREAKING_BRANCH=main`、`go test -race -count=1 -shuffle=on ./pkg/mq ./services/data/internal/service ./services/data/internal/data/dlq` 及这三个包的 `golangci-lint run` 通过。同参数复跑主题解析 fuzz 30 秒，执行 77273 次。
- 基线 `e1bc224a` 上执行 `go test -race -shuffle=on -count=1 ./services/processor/... ./services/data/... ./services/rule/... ./pkg/mq/... ./api/...`，59 个含测试的包通过。对 processor 的 server、data 层及 data 的 pg、dlq、server 执行 `go test -race -count=1 -tags=integration -timeout=30m -p=2 -v` 选跑上行、证据、重放与恢复等 31 个顶层用例，全部通过。
- `make proto`、`make -j2 lint-proto lint-breaking BREAKING_BRANCH=main` 通过。生成文件与错误码目录一致，`buf breaking` 通过。
- `cd api && go test -run '^TestEventSamples$' -update-event-samples` 生成六份样例，随后重新读取并校验通过。
- `go test ./pkg/mq -run='^$' -fuzz='^FuzzParseEventSubject$' -fuzztime=30s -parallel 2` 通过，执行 269316 次。
- `go test -race -count=1 ./services/data/internal/data/dlq ./services/data/internal/biz/dlq` 通过，含请求主题匹配和消息规范与重放登记一致性检查。
- `go test -race -count=1 -shuffle=on ./api/... ./pkg/mq/... ./services/data/... ./services/processor/... ./services/apigw/... ./services/rule/...` 覆盖 64 个含测试的包，全部通过。
- `go test -count=1 -coverprofile=tmp/mq.cover ./pkg/mq`、`go tool cover -func=tmp/mq.cover` 显示包覆盖率 96.5%，`ParseEventSubject` 和 `eventID` 均为 100%。
- `npx --yes markdownlint-cli2@0.24.0` 检查 768 份文档，无告警。`./scripts/check-change-record.sh --names`、`git diff --check` 与改动 Go 文件的 `golangci-lint fmt --diff` 通过。
- `golangci-lint run --allow-parallel-runners ./api ./pkg/mq ./services/data/internal/{biz,data/dlq,service} ./services/data/server ./services/apigw/server` 修正一处条件换行后复验，无告警。死信重放包的 `-race` 复验通过。
- `make lint` 初次运行时 Go 检查超时，修正上述换行后完整复跑通过。工作区和 tools 均无 Go 告警，Squawk 只报告已登记的 25 项历史发现。

### 2.4 遗留问题与后续事项

本项交付协议与共享解析能力。按 [DP-2 至 DP-8](design/p4-dataplane.md) 分批实现新事件的消费、存储与查询、计划格式 2 读写和完整身份复核、重算任务及运行授权。各服务切换前保留既有发布范围。
