# 0277 P4 QT-1 配额、计量与仪表盘契约

| 项目 | 内容 |
|---|---|
| 编号 | 0277 |
| 日期 | 2026-12-28 |
| 阶段 | P4 批次 1 |
| 状态 | 已完成 |
| 关联 | [QT-1](design/p4-quota.md)、[共享契约](design/p4-contracts.md)、[实施顺序](design/p4.md) |

## 一、计划

### 1.1 背景与目标

明确套餐覆盖值、配额批查及用量采样的接口。

### 1.2 范围

- 做：proto：iam 字段与 `BatchGetTenantQuotas`、`storage_tier` 可更新、`common/v1/usage.proto`、data 三个服务、`device.SummarizeDevices`。
- 不做：后续批次的业务处理、数据库迁移和上线切换。

### 1.3 方案要点

以 P4 共享契约和专题中的 QT-1 为准。保留旧字段号，补充边界校验与兼容样例，集中核对生成结果及第 9 版权限目录。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam、data 和用量提供方 |
| API / proto | 增量声明，保持已发布接口兼容 |
| 数据库 / 迁移 | 无迁移 |
| 事件契约 | 租户更新与用量相关载荷 |
| 配置 / 部署 | 无新增部署单元或开关 |

### 1.5 风险与回滚

旧客户端可能读不到新增键，保留既有字段与更新语义。在使用方启用前可回退本项变更，启用后先停用相关功能并保留已发布契约。

### 1.6 验证方式

`buf lint`、`buf breaking`、api-linter 通过，生成代码无差异。集成后执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `api/proto/iot/data/v1/{usage,statistics,dashboard}_service.proto` | 用量、统计与仪表盘共 11 个北向方法，声明 HTTP 路由、主体、权限、审计和参数校验 |
| 新增 | `api/quota_contract_test.go`、`services/data/internal/service/usage_contract_test.go`、`services/iam/internal/service/quota_contract_test.go` | 固定权限与字段兼容性，验证 17 个配额键、批量上限、查询窗口、更新掩码及样本缺失与零值的区别 |
| 新增 | `docs/0277-p4-quota-contracts.md` | 本次改动记录 |
| 修改 | `api/proto/iot/iam/v1/{tenant_service,events}.proto` | 区分套餐默认值、租户覆盖值和有效限额，开放更新存储档位，补充租户事件字段语义 |
| 修改 | `api/proto/iot/{iam,device,product,rule,command,pki}/v1/internal_service.proto` | 六方复用批量用量消息，增加 IAM 限额批查与设备按授权范围汇总 |
| 修改 | `api/proto/iot/data/v1/audit.proto` | 仪表盘审计摘要只含显示名与布局字节数 |
| 新增 / 修改 | `api/gen/go/iot/`、`api/gen/openapi/iot/` | 同步生成上述契约的 Go、gRPC、HTTP 转码和 OpenAPI 文件 |
| 修改 | `api/pki_contract_test.go`、`services/{device,iam,product}/server/authorizer_test.go`、`services/product/server/server_integration_test.go` | 核对用量内部权限、启动前授权默认值和产品服务对未授权调用的拒绝 |
| 修改 | `services/device/server/server_integration_test.go` | 为本项新增的内部方法补合法请求，逐一验证未授权身份被拒绝 |
| 修改 | `services/iam/internal/data/catalog/catalog_test.go` | 对账 PKI 新增内部权限，保持租户角色隔离断言 |
| 修改 | `api/proto/iot/{device,iam}/v1/types.proto` | 目标范围携带资源授权主体、角色和动作，设备汇总按读权限校验。产品配置查询的注释注明 pki 与 ota 在业务接入时再登记 |
| 修改 | `api/proto/iot/device/v1/device_operations.proto`、`services/device/internal/service/internal_targets_test.go` | 随目标范围新增资源授权字段，限制 Jobs 的批量影子写入只使用原有数据范围 |
| 修改 | `test/internal/p3routes/{implementation,routes}_test.go` | 扩展内部方法计数，核验新方法只登记契约，既有方法必须有实现，全部方法继续通过授权矩阵 |
| 删除 | 无 | 保留已发布字段及方法 |

### 2.2 与计划的偏差

按[共享契约第 10 节](design/p4-contracts.md#10-上线顺序与开关)统一发布。下列验证覆盖本任务的完整契约。清单中的消息、内部方法及相关测试先独立提交，北向 RPC 声明、对应的转码生成物和路由断言随 [0285](0285-p4-iam-contracts-and-catalog.md) 与第 9 版权限目录一并合入。

批次内分工由 DP-1 提供 `common/v1/usage.proto`，OT-1 声明 OTA 的第七个用量方法，`TargetScope` 包含共享授权字段。设备统计已校验授权动作只能缺省或为 READ。沿用现有错误码，无新增依赖、迁移或部署变更。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 通过，本批累计变更行覆盖率 99.61%。
- 首次单独检查 QT-1 时，gocritic 提示产品服务授权用例只有一个分支。已使用单条件判断，PG4-01 加入清理方法后再合并校验。

- `go test -race -shuffle=on -count=1 ./services/device/internal/service` 在合并版本通过。覆盖授权主体、角色上限、动作与 Jobs 写入范围的正反例。

- `make proto lint-proto lint-breaking` 通过，覆盖 Buf 格式、规范与相对 main 的兼容性检查、api-linter、错误码唯一性与文档一致性。再次生成后，`api/gen` 与 `docs/api/error-codes.md` 的 SHA-256 清单无差异。
- `go test -race -shuffle=on -count=1 ./api/... ./services/{data,iam}/internal/service ./services/{iam,device,product}/server ./pkg/{iamclient,deviceclient,productclient}` 通过。
- `go test -tags integration -race -count=1 -shuffle=on -run '^TestServeAllRPCsAuthorized$' ./services/product/server` 通过，覆盖无令牌、用户、应用与各服务身份。
- `golangci-lint run --allow-parallel-runners ./api ./services/{iam,data}/internal/service ./services/{iam,product,device}/server` 通过，零告警。

### 2.4 遗留问题与后续事项

IA-01 汇总第 9 版权限目录。QT-3 实现限额批查与租户更新，QT-7、IA-12、CR-6、OT-5 分别实现用量读取，QT-8 配置采样调用授权。QT-10 实现北向接口、对象与数据范围授权，校验实际日期、时区和布局 JSON 的 256 KiB 限制。
