# 0275 P4 JB-1 批量任务与执行回报契约

| 项目 | 内容 |
|---|---|
| 编号 | 0275 |
| 日期 | 2026-12-28 |
| 阶段 | P4 批次 1 |
| 状态 | 已完成 |
| 关联 | [JB-1](design/p4-jobs.md)、[共享契约](design/p4-contracts.md)、[实施顺序](design/p4.md) |

## 一、计划

### 1.1 背景与目标

统一任务操作、状态流转、执行结果和暂停语义。

### 1.2 范围

- 做：proto：`JobService`、`Job`、内部回报方法、`events.proto`、错误码、`JobExecutionRecord`、`TaskUpdate.STATE_PAUSED`。
- 不做：后续批次的业务处理、数据库迁移和上线切换。

### 1.3 方案要点

以 P4 共享契约和专题中的 JB-1 为准。保留旧字段号，补充边界校验与兼容样例，集中核对生成结果及第 9 版权限目录。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | command、ota、push |
| API / proto | 增量声明，保持已发布接口兼容 |
| 数据库 / 迁移 | 无迁移 |
| 事件契约 | 任务状态变化与逐次执行归档 |
| 配置 / 部署 | 无新增部署单元或开关 |

### 1.5 风险与回滚

重试与最终成功可能混淆，区分每次尝试与任务汇总。在使用方启用前可回退本项变更，启用后先停用相关功能并保留已发布契约。

### 1.6 验证方式

`buf breaking` 通过，TEST-37 样例入库。集成后执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0275-p4-job-contracts.md` | 本记录 |
| 新增 | `api/proto/iot/command/v1/{job,job_service,events}.proto` | 八个北向方法、六种操作和六种目标、放行策略、统计、执行明细、上传资源与任务变化事件 |
| 新增 | `api/gen/go/iot/command/v1/{events,job,job_service,job_service_grpc}.pb.go`、`job_service.pb.gw.go`，`api/gen/openapi/iot/command/v1/{events,job,job_service}.swagger.json` | Go、gRPC、HTTP 转码与 OpenAPI 生成物 |
| 新增 | `api/p4_jobs_test.go`、`services/command/internal/service/job_contract_test.go` | 核对授权、审计、路由、敏感标注和样例，验证创建参数、OTA 判定、调度、阶段、分页、计数与暂停状态 |
| 新增 | `api/testdata/events/iot.command.job.{changed,task_updated}.v1.binpb` | 同一次任务暂停的领域事件和实时提示，按 TEST-37 固定二进制 |
| 新增 | `api/testdata/rpc/command/report_job_executions_{request,response}.textproto` | 覆盖同序的已应用、冲突与未找到三种结论，首项关联 OTA 升级准备样例 |
| 修改 | `api/proto/iot/command/v1/{audit,errors,internal_service}.proto` | 任务级审计摘要，新增 9 个接口错误及 5 个记录原因，内部批量回报按执行和尝试序号幂等 |
| 修改 | `api/proto/iot/event/v1/task.proto`、`api/proto/iot/push/v1/realtime.proto`、`api/events_sample_test.go` | 新增仅限 Jobs 的暂停状态，明确按更新时间合并，登记两份样例 |
| 修改 | `api/gen/go/iot/command/v1/{audit,errors,errors_errors,internal_service,internal_service_grpc}.pb.go`、`api/gen/go/iot/{event/v1/task,push/v1/realtime}.pb.go`、`docs/api/error-codes.md` | 同步既有生成物与错误目录 |
| 修改 | `services/command/internal/{biz,service}/errors.go` | 为新增原因提供中英文错误模板 |
| 修改 | `test/internal/pushclient/{state,state_test}.go` | 识别暂停后恢复、持续任务进度降低，拒绝乱序旧提示 |
| 修改 | `docs/standards/api-design.md` | API-71 链接任务接口，API-80 登记双方内部按执行尝试幂等的例外 |
| 修改 | `test/internal/p3routes/{implementation,routes}_test.go` | 扩展内部方法计数，核验新方法只登记契约，既有方法必须有实现，全部方法继续通过授权矩阵 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

按[共享契约第 10 节](design/p4-contracts.md#10-上线顺序与开关)统一发布。下列验证覆盖本任务的完整契约。清单中的消息、内部方法及相关测试先独立提交，北向 RPC 声明、对应的转码生成物和路由断言随 [0285](0285-p4-iam-contracts-and-catalog.md) 与第 9 版权限目录一并合入。

- `JobExecutionRecord` 和逐次执行归档的二进制样例随 DP-1 统一加入 `DeviceEvent`，已核对六种操作与五种终态的编号。command 的用量采样方法归 QT-1，权限目录第 9 版归 IA-01。
- 在接口定义时一并登记 API-71、API-80，依据 ADR-0061 和 ADR-0062。既有推送示例客户端按枚举值大小推断终态，会忽略暂停后的恢复。为 Jobs 增加按更新时间归并的分支，普通长任务保持原规则。
- 未引入第三方依赖。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 通过，本批累计变更行覆盖率 99.60%。
- `make proto` 与 `make -j2 lint-proto lint-breaking BREAKING_BRANCH=main` 通过，错误原因无重名，API 规范与兼容性检查通过。再次执行 `make proto`，`sha256sum --check` 核对生成物与错误目录，内容一致。
- `go test ./api -run TestEventSamples -count=1 -update-event-samples` 生成新增样例并解码，既有样例未变。
- `go test -race -count=1 -shuffle=on ./api/... ./services/command/... ./services/push/... ./test/internal/pushclient ./pkg/lro ./services/apigw/...` 通过。
- `golangci-lint run --allow-parallel-runners ./api/... ./services/command/... ./test/internal/pushclient ./services/push/...` 报告 0 个问题。
- `markdownlint-cli2 --no-globs` 检查本记录、错误目录与 API 规范，`./scripts/check-change-record.sh --names` 和 `git diff --check` 均通过。

### 2.4 遗留问题与后续事项

JB-2 起实施持久化与任务执行。JB-7 处理 OTA 回报，JB-9 接入北向服务并实现权限复核、动态 JSON 编码后字节上限、CSV 校验和实时推送权限登记。JB-14 继续维护数据库与消息规范。本次没有启用线上入口。
