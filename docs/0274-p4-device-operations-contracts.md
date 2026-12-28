# 0274 P4 DO-1 影子、配置、设备文件与分片协议

| 项目 | 内容 |
|---|---|
| 编号 | 0274 |
| 日期 | 2026-12-28 |
| 阶段 | P4 批次 1 |
| 状态 | 已完成 |
| 关联 | [DO-1](design/p4-device-ops.md)、[共享契约](design/p4-contracts.md)、[实施顺序](design/p4.md) |

## 一、计划

### 1.1 背景与目标

冻结设备运维的业务接口、分片报文与设备错误码。

### 1.2 范围

- 交付三个北向服务及校验、权限声明，补齐第 8.2 节的内部方法、`ResolveDeviceTargets` 的两个字段、`Device.reported_tags`、`RuleScopeDevice.reported_tags`、`RuleActionNode.write_shadow`、第 8.3 节的错误原因。实现 `protocol/chunk` 编解码。`protocol/alink` 按[设备协议](protocol/device-protocol-v1.md)第 4.5 节追加全部 P4 专用映射，包括凭据的 6600、6601、6603、6902。菜单与角色模板由 [IAM](design/p4-iam.md) 的 IA-01 汇总。
- 后续批次再实现业务处理、数据库迁移和上线切换。

### 1.3 方案要点

以 P4 共享契约和专题中的 DO-1 为准。保留旧字段号，补充边界校验与兼容样例，集中核对生成结果及第 9 版权限目录。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | device、command、rule |
| API / proto | 增量声明，保持已发布接口兼容 |
| 数据库 / 迁移 | 无迁移 |
| 事件契约 | 设备上报标签变更语义 |
| 配置 / 部署 | 无新增部署单元或开关 |

### 1.5 风险与回滚

分片长度与错误码容易漂移，按向量和协议表比对。在使用方启用前可回退本项变更，启用后先停用相关功能并保留已发布契约。

### 1.6 验证方式

`buf lint`、`buf breaking` 通过，每个北向方法都有权限码。向量 V1～V4，fuzz 30 秒无失败，覆盖率 ≥ 80%。协议第 4.5 节专用映射表与 `reasonCodes` 逐行比对，缺一行或取值不同时测试失败，表中按场景另给的取值由调用方换算，不在比对范围。集成后执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0274-p4-device-operations-contracts.md` | 记录实施范围和验证结果 |
| 新增 | `api/proto/iot/device/v1/{device_shadow_service,product_config_service,device_file_service,device_operations}.proto` | 12 个北向方法、内部请求和响应，含校验、审计、敏感字段及资源声明 |
| 新增 | `api/gen/go/iot/device/v1/`、`api/gen/openapi/iot/device/v1/` 下上述四份契约的生成文件 | 生成 Go 消息、gRPC、REST 转码及 OpenAPI 定义 |
| 新增 | `api/device_operations_contract_test.go`、`services/device/internal/service/operations_contract_test.go`、`services/rule/internal/service/engine/shadow_contract_test.go` | 核对路由、鉴权、字段号、边界值、错误码转换和影子动作 |
| 新增 | `protocol/chunk/{request,reply,chunk_test,fuzz_test}.go` | 解析分片请求，裁剪文件区间，编码应答，校验长度与 CRC-32 |
| 新增 | `protocol/alink/operations_test.go`、`protocol/alink/testdata/{config_push,shadow_reply,shadow_control,shadow_delta}.json` | 共享四份下行报文样例，逐字节核对编解码，复算样例配置的 SHA-256 |
| 修改 | `api/proto/iot/device/v1/{audit,device_service,errors,events,internal_service,rule_scope}.proto`、`api/proto/iot/rule/v1/definition.proto` | 追加审计摘要、上报标签、错误原因 60～71、四个内部方法、候选设备与分组快照、写影子动作 |
| 修改 | `api/gen/{go,openapi}/iot/{device,rule}/v1/` 中对应生成文件、`docs/api/error-codes.md` | 同步消息、客户端和错误码目录 |
| 修改 | `protocol/alink/{alink,code,encode_test,fuzz_test}.go` | 共用报文 ID 校验，补齐设备协议第 4.5 节的映射，测试直接读取协议逐行比对 |
| 修改 | `services/device/internal/{biz,service}/errors.go`、`services/device/server/authorizer_test.go` | 登记领域错误、中英文模板和内部方法鉴权测试 |
| 修改 | `services/device/server/server_integration_test.go` | 为本项新增的内部方法补合法请求，逐一验证未授权身份被拒绝 |
| 修改 | `test/internal/p3routes/{implementation,routes}_test.go` | 扩展内部方法计数，核验新方法只登记契约，既有方法必须有实现，全部方法继续通过授权矩阵 |
| 删除 | 无 | 保留既有字段与接口 |

### 2.2 与计划的偏差

按[共享契约第 10 节](design/p4-contracts.md#10-上线顺序与开关)统一发布。下列验证覆盖本任务的完整契约。清单中的消息、内部方法及相关测试先独立提交，北向 RPC 声明、对应的转码生成物和路由断言随 [0285](0285-p4-iam-contracts-and-catalog.md) 与第 9 版权限目录一并合入。

范围未变。内部消息按用途单列在 `device_operations.proto`，四个 RPC 仍归属现有 `InternalService`。创建配置时将元数据与原始内容一同放在请求体，避免 1 MiB 文件进入 URL，方法旁已说明对应 AIP 例外。未增加依赖。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 通过，本批累计变更行覆盖率 99.59%。
- `make proto lint-proto lint-breaking BREAKING_BRANCH=main` 通过。生成代码与错误码目录一致，未发现破坏性变更。
- `go test -count=1 -race -cover -shuffle=on ./protocol/chunk ./protocol/alink ./api/... ./services/device/... ./services/rule/internal/service/... ./services/apigw/internal/service/...` 通过。分片包覆盖率 100%，Alink 包覆盖率 98.4%。向量 V1～V4、协议专用映射表、12 个北向方法与四个内部方法均已核对。
- `go test -run='^$' -fuzz='^FuzzParseRequest$' -fuzztime=30s -parallel=2 ./protocol/chunk` 通过。按相同参数执行 `FuzzDecode` 也通过，两项均无失败样例。
- `golangci-lint run --allow-parallel-runners ./api ./protocol/chunk ./protocol/alink ./services/device/internal/biz ./services/device/internal/service ./services/device/server ./services/rule/internal/service/engine` 通过。device 与 rule 模块分别执行 `GOWORK=off go mod tidy -diff` 无差异。

### 2.4 遗留问题与后续事项

IA-01 汇总第 9 版权限目录。DO-3 登记内部调用方，后续任务按设计接入影子、配置、文件及 SDK。此次只交付契约和共享编解码，未启用新的业务入口。
