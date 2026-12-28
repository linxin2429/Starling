# 0278 P4 PG4-01 三级清理请求、核实与回执契约

| 项目 | 内容 |
|---|---|
| 编号 | 0278 |
| 日期 | 2026-12-28 |
| 阶段 | P4 批次 1 |
| 状态 | 已完成 |
| 关联 | [PG4-01](design/p4-purge.md)、[共享契约](design/p4-contracts.md)、[实施顺序](design/p4.md) |

## 一、计划

### 1.1 背景与目标

确保清理参与方能向资源归属方核实范围与轮次。

### 1.2 范围

- 定义 `common/v1/purge.proto`、三个编排方的内部方法、`ListTenantDeviceIds`、租户新方法与状态、错误枚举和三个事件，补充 `events.proto` 中旧删除事件的注释。
- 业务处理、数据库迁移和上线切换留给后续批次。

### 1.3 方案要点

以 P4 共享契约和专题中的 PG4-01 为准。保留旧字段号，补充边界校验与兼容样例，集中核对生成结果及第 9 版权限目录。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | device、product、iam |
| API / proto | 增量声明，保持已发布接口兼容 |
| 数据库 / 迁移 | 无迁移 |
| 事件契约 | 设备、产品和租户的清理请求 |
| 配置 / 部署 | 无新增部署单元或开关 |

### 1.5 风险与回滚

旧删除事件不能触发不可逆操作，保留其原有载荷。在使用方启用前可回退本项变更，启用后先停用相关功能并保留已发布契约。

### 1.6 验证方式

`buf lint`、`buf breaking` 通过，权限码登记测试通过。集成后执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `api/proto/iot/common/v1/purge.proto` | 三种清理提醒共用载荷。回源结果约束范围和目标，回执校验轮次、对象去重、到期时间和完成条件 |
| 新增 | `api/gen/go/iot/common/v1/purge.pb.go`、`api/gen/openapi/iot/common/v1/purge.swagger.json` | 共享消息的 Go 与 OpenAPI 生成物 |
| 新增 | `api/p4_purge_contract_test.go`、`api/testdata/events/iot.{device.device,product.product,iam.tenant}.purge_requested.v1.binpb` | 固定事件字节样例、载荷边界、权限和审计要求、HTTP 映射、字段号及错误编号 |
| 新增 | `services/{device,iam}/internal/service/purge_contract_test.go` | 验证租户设备分页、注销申请与撤回、旧状态兼容、清理范围和回执边界 |
| 新增 | `docs/0278-p4-purge-contracts.md` | 记录本次契约和验证范围 |
| 修改 | `api/proto/iot/{device,product,iam}/v1/internal_service.proto` | 三域增加 `ResolvePurge`、`ReportPurge`。device 增加 `ListTenantDeviceIds`，iam 状态快照增加 `purge_phase`，旧调用方继续看到停用 |
| 修改 | `api/proto/iot/{device,product}/v1/events.proto`、`api/events_sample_test.go` | 旧删除事件仅表示软删除。三个新样例纳入兼容性检查 |
| 修改 | `api/proto/iot/iam/v1/tenant_service.proto` | 申请注销、撤回、查看清除证明三个用户接口，增加状态、申请时间与冷静期截止时间 |
| 修改 | `api/proto/iot/{common,iam}/v1/errors.proto`、`pkg/errorx/errorx.go`、`services/iam/internal/{biz,service}/errors.go` | 两个共享错误、六个租户错误与 IAM 中英文消息 |
| 修改 | `api/gen/go/iot/{common,iam,device,product}/v1/*.pb.go`、`api/gen/go/iot/iam/v1/tenant_service.pb.gw.go`、`api/gen/openapi/iot/{iam/v1/tenant_service,product/v1/internal_service}.swagger.json`、`docs/api/error-codes.md` | 更新消息、服务桩、网关、接口文档和错误码索引 |
| 修改 | `services/{device,product,iam}/server/authorizer_test.go`、`services/apigw/server/{backends,register_docs}_test.go` | 补齐拒绝访问计数、路由数量及 OpenAPI 用户令牌校验 |
| 修改 | `docs/design/p4-purge.md`、`docs/standards/error-codes.md` | 补记上报幂等字段、共享错误与重试语义 |
| 修改 | `services/device/server/server_integration_test.go` | 为本项新增的内部方法补合法请求，逐一验证未授权身份被拒绝 |
| 修改 | `services/product/server/server_integration_test.go` | 校验产品清理请求及默认拒绝矩阵 |
| 修改 | `test/internal/p3routes/{implementation,routes}_test.go` | 扩展内部方法计数，核验新方法只登记契约，既有方法必须有实现，全部方法继续通过授权矩阵 |
| 删除 | 无 | 保留现有字段号与事件载荷 |

### 2.2 与计划的偏差

按[共享契约第 10 节](design/p4-contracts.md#10-上线顺序与开关)统一发布。下列验证覆盖本任务的完整契约。清单中的消息、内部方法及相关测试先独立提交，北向 RPC 声明、对应的转码生成物和路由断言随 [0285](0285-p4-iam-contracts-and-catalog.md) 与第 9 版权限目录一并合入。

根据 API-80 和 API-83，在专题原列出的六个回执字段后追加可选的 `request_id = 7`，服务重试同一次上报时沿用请求标识。清理范围和轮次仍由编排方核实，参与方身份仍取自服务令牌。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 通过，本批累计变更行覆盖率 99.61%。
- `make proto`、`make -j2 lint-proto lint-breaking` 通过。buf 兼容性检查以本地 `main` 为基线。
- `go test ./api -run '^TestEventSamples$' -update-event-samples` 写入三个新样例，已有样例未变化。
- `go test -race -count=1 -shuffle=on ./api/... ./services/{iam,device,product,apigw}/server ./services/iam/internal/{biz,service} ./services/{device,product,apigw}/internal/service ./pkg/{errorx,httpx,grpcx,mq}` 通过。
- `golangci-lint run --allow-parallel-runners ./api ./pkg/errorx ./services/iam/internal/{biz,service} ./services/device/internal/service ./services/{iam,device,product,apigw}/server` 无告警。

### 2.4 遗留问题与后续事项

- 本批由 IA-01 汇总第 9 版权限目录并核对注册结果，集成分支执行 `make ci`。
- PG4-02 起实现参与方与编排逻辑，再由各服务接入调用方授权、持久化、租户注销和事件订阅。本次未启用清理。
