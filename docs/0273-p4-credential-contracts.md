# 0273 P4 CR-1 设备注册与租户 CA 契约

| 项目 | 内容 |
|---|---|
| 编号 | 0273 |
| 日期 | 2026-12-28 |
| 阶段 | P4 批次 1 |
| 状态 | 已完成 |
| 关联 | [CR-1](design/p4-credentials.md)、[共享契约](design/p4-contracts.md)、[实施顺序](design/p4.md) |

## 一、计划

### 1.1 背景与目标

让注册与证书绑定各端使用一致的凭据检查和请求格式。

### 1.2 范围

- 做：proto：两个内部服务的方法与字段、`TenantCaService`、事件与样本、错误 reason；`devicesign.ParseRegisterFields`；密钥与签名算法检查移到 `pkg/crypto`。
- 不做：后续批次的业务处理、数据库迁移和上线切换。

### 1.3 方案要点

以 P4 共享契约和专题中的 CR-1 为准。保留旧字段号，补充边界校验与兼容样例，集中核对生成结果及第 9 版权限目录。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | device、pki、connector |
| API / proto | 增量声明，保持已发布接口兼容 |
| 数据库 / 迁移 | 无迁移 |
| 事件契约 | 租户 CA 变化 |
| 配置 / 部署 | 无新增部署单元或开关 |

### 1.5 风险与回滚

错误放宽证书约束可能误认证，保留原 PKI 回归并测试拒绝路径。在使用方启用前可回退本项变更，启用后先停用相关功能并保留已发布契约。

### 1.6 验证方式

`buf breaking` 通过，解析 fuzz 通过，pki 原有测试不变。集成后执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0273-p4-credential-contracts.md` | CR-1 计划与验证记录 |
| 新增 | `api/proto/iot/device/v1/registration.proto`、`api/proto/iot/pki/v1/tenant_ca_service.proto` | 注册、JITP、设备状态消息和租户 CA 的 9 个北向方法。签名与设备密钥标为机密 |
| 新增 | `api/gen/go/iot/{device/v1/registration,pki/v1/tenant_ca_service}*.go`、`api/gen/openapi/iot/{device/v1/registration,pki/v1/tenant_ca_service}.swagger.json` | 对应消息、gRPC、网关和 OpenAPI 生成物 |
| 新增 | `api/p4_credential_contract_test.go`、`api/testdata/events/iot.pki.tenant_ca.changed.v1.binpb` | 核对 HTTP 路由、内部授权、敏感字段、旧消息兼容性和新事件样例 |
| 新增 | `protocol/devicesign/register{,_test}.go`、`pkg/crypto/x509{,_test}.go` | 复用 MQTT 解析规则处理 HTTPS 的注册字段，转交原始过期时间及小写签名。集中实现公钥和签名算法策略 |
| 新增 | `services/device/internal/service/registration_contract_test.go`、`services/pki/internal/service/tenant_ca_contract_test.go` | 验证签名、租户身份、批量上限、单字段 PATCH、证书与 CRL 大小以及信任集合单页大小 |
| 修改 | `api/proto/iot/device/v1/{internal_service,audit,errors}.proto` | 增加 4 个内部方法、注册审计及错误号 40～42 |
| 修改 | `api/proto/iot/pki/v1/{internal_service,device_certificate_service,audit,events,errors}.proto` | 增加 5 个内部方法，扩展首次使用、精简 CRL、签发方和轮换字段。补充信任变化事件、吊销原因、审计和错误号 7～16 |
| 修改 | `api/gen/go/iot/{device,pki}/v1/`、`api/gen/openapi/iot/pki/v1/device_certificate_service.swagger.json`、`docs/api/error-codes.md` | 同步受影响的消息、服务、错误定义和接口文档 |
| 修改 | `api/{events_sample,pki_contract}_test.go`、`protocol/devicesign/devicesign.go` | 登记新样例和各方法权限，说明注册签名的使用范围 |
| 修改 | `services/device/internal/{biz,service}/errors.go`、`services/device/server/authorizer_test.go` | 新增设备错误及英文文案，检查拒绝计数覆盖全部内部方法 |
| 修改 | `services/pki/go.mod`、`services/pki/internal/{biz/errors,data/sign,service/internal,service/certificates_test}.go` | 复用原有 protovalidate v1.4.0（Apache-2.0）做服务层契约测试，改为直接依赖。签发调用共享策略，新增 PKI 错误、英文文案及枚举核对 |
| 修改 | `services/pki/server/signing_integration_test.go`、`services/connector/internal/data/certificates/fixtures_test.go` | 补测尚未授权的内部方法，适配扩充后的客户端接口 |
| 修改 | `services/device/server/server_integration_test.go` | 为本项新增的内部方法补合法请求，逐一验证未授权身份被拒绝 |
| 修改 | `services/iam/internal/data/catalog/catalog_test.go` | 对账 PKI 新增内部权限，保持租户角色隔离断言 |
| 修改 | `test/internal/p3routes/{implementation,routes}_test.go` | 扩展内部方法计数，核验新方法只登记契约，既有方法必须有实现，全部方法继续通过授权矩阵 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

按[共享契约第 10 节](design/p4-contracts.md#10-上线顺序与开关)统一发布。下列验证覆盖本任务的完整契约。清单中的消息、内部方法及相关测试先独立提交，北向 RPC 声明、对应的转码生成物和路由断言随 [0285](0285-p4-iam-contracts-and-catalog.md) 与第 9 版权限目录一并合入。

- 新增 `Password.RegisterSignature`，使 connector 能把 MQTT 口令中的 `et` 原文和小写十六进制签名转交 device，避免二次解析。普通口令和零值不返回签名。
- PKI 原有的 CSR、签发和算法用例保持不变。覆盖全部错误枚举与内部方法的两处测试需同步新增项。原有两个方法仍检查 connector 可调用，新方法在开放前检查拒绝调用。
- 按 API-113，创建必填项及 PATCH 显式清空的判断留给业务层。更新和删除所需的 `etag` 也可经 `If-Match` 传递，按 API-41 留给服务层合并校验。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 通过，本批累计变更行覆盖率 99.53%。
- `make proto lint-proto lint-breaking BREAKING_BRANCH=main` 通过。`go test -count=1 -run '^TestEventSamples$' ./api -update-event-samples` 生成新的 CA 事件，旧吊销样例字节未改。
- `go test -race -shuffle=on -count=1 -coverprofile=tmp/final-cover.out ./api ./pkg/crypto ./protocol/devicesign ./services/connector/internal/data/certificates ./services/device/... ./services/pki/...` 通过。devicesign 覆盖率 100%，crypto 覆盖率 97.3%。同范围 `golangci-lint run --allow-parallel-runners` 零告警。
- `go test -race -count=1 -tags integration -timeout 15m ./services/pki/...` 和 `go test -race -count=1 -tags integration -timeout 10m ./services/connector/internal/data/certificates` 均通过。
- `go test -run='^$' -fuzz='^FuzzParseRegisterFields$' -parallel=2 -fuzztime=45s ./protocol/devicesign` 通过，执行 2,635,272 次。`go test -run='^$' -fuzz='^FuzzCSR$' -parallel=1 -fuzztime=30s ./services/pki/internal/data` 通过，执行 61,734 次。

### 2.4 遗留问题与后续事项

本次只增加契约和共用校验。设备注册、租户 CA 管理、JITP 绑定、轮换、鉴权白名单和 NATS 授权由 CR-2 起的实施任务按首次使用顺序接入。设备码映射由 DO-1 统一维护，租户用量接口由 QT-1 定义，北向权限目录由 IA-01 汇总。
