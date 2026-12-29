# 0276 P4 OT-1 升级包与设备模块契约

| 项目 | 内容 |
|---|---|
| 编号 | 0276 |
| 日期 | 2026-12-28 |
| 阶段 | P4 批次 1 |
| 状态 | 已完成 |
| 关联 | [OT-1](design/ota.md)、[共享契约](design/p4-contracts.md)、[实施顺序](design/p4.md) |

## 一、计划

### 1.1 背景与目标

为升级包校验与批量放行提供统一的结果模型。错误模板按 ERR-40～42 在 OTA 模块实现。

### 1.2 范围

- 声明 `iot.ota.v1` 全部服务、错误、审计和 `OtaModuleRecord`，建立承载错误码中英文模板的最小模块，沿用既有 `services/*` 依赖矩阵。
- 业务处理、数据库迁移和上线切换由后续批次完成。

### 1.3 方案要点

以 P4 共享契约和专题中的 OT-1 为准。保留旧字段号，补充边界校验与兼容样例，集中核对生成结果及第 9 版权限目录。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | ota、command、device |
| API / proto | 增量声明，保持已发布接口兼容 |
| 数据库 / 迁移 | 无迁移 |
| 事件契约 | 模块版本归档及审计 |
| 配置 / 部署 | 无新增部署单元或开关 |

### 1.5 风险与回滚

错误的可升级结论会改变任务状态，区分整批错误和逐项判定。在使用方启用前可回退本项变更，启用后先停用相关功能并保留已发布契约。

### 1.6 验证方式

`make lint`、`buf breaking`、契约样例通过。集成后执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `api/proto/iot/ota/v1/{ota_package_service,ota_device_module_service,ota_signing_key_service,internal_service,errors,audit}.proto` | 为升级包、设备模块和公钥定义 10 个北向方法，为 command 和 data 定义 3 个内部方法，声明 11 个错误原因和升级包及平台任务审计摘要 |
| 新增 | `api/gen/go/iot/ota/v1/`、`api/gen/openapi/iot/ota/v1/` | 生成 14 个 Go 文件及 6 个 OpenAPI 文件，内部服务不暴露 HTTP 路由 |
| 新增 | `api/ota_contract_test.go`、`api/testdata/rpc/ota/{get_upgrade_package,prepare_upgrades}_{request,response}.textproto` | 固定 HTTP、权限、敏感字段、用量采样共享类型及升级放行的四种结论，执行二进制往返测试 |
| 新增 | `api/testdata/events/iot.ota.verify.step_scheduled.v1.binpb`、本记录 | 升级包内容核对的 `TaskStep` 兼容样例 |
| 新增 | `services/ota/go.{mod,sum}`、`services/ota/internal/biz/errors.go`、`services/ota/internal/service/{errors,errors_test,validation_test}.go` | 定义领域错误与英文模板，核对中英文覆盖及错误类别，对创建、更新、批量放行等请求和响应运行字段与跨字段约束测试 |
| 修改 | `api/events_sample_test.go`、`docs/api/error-codes.md`、`go.work` | 登记核对任务事件，刷新错误码清单，接入 ota 模块 |
| 删除 | 无 | 保留已发布接口与事件样例 |

### 2.2 与计划的偏差

按[共享契约第 10 节](design/p4-contracts.md#10-上线顺序与开关)统一发布。下列验证覆盖本任务的完整契约。清单中的消息、内部方法及相关测试先独立提交，北向 RPC 声明、对应的转码生成物和路由断言随 [0285](0285-p4-iam-contracts-and-catalog.md) 与第 9 版权限目录一并合入。

- DP-1 统一维护 `DeviceEvent`、`OtaModuleRecord` 与样例及 `common.v1` 的租户用量消息。JB-1 维护反向的 `ReportJobExecutions` 样例及 API-80 两项幂等例外，IA-01 汇总第 9 版权限目录。首台设备的执行 ID 和尝试序号在双向样例中保持一致。
- 公钥列表没有固定数量上限，依 API-53 支持分页。单台设备最多 20 个模块，按设计一次返回。
- 为满足 ERR-40～42，OT-1 先建立含错误模板与测试的 ota 模块。`AGENTS.md` 与 archcheck 既有 `services/*` 规则已覆盖该模块。测试沿用仓库内的 `buf.build/go/protovalidate`（Apache-2.0）验证 CEL 规则，沿用 `google.golang.org/protobuf`（BSD-3-Clause）读取契约样例，没有为全仓引入新的第三方库。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 通过，本批累计变更行覆盖率 99.61%。
- `make proto lint-proto lint-breaking BREAKING_BRANCH=main` 通过。再次执行 `make proto`，OTA 生成文件与错误码清单的 SHA-256 校验值均一致。
- `make tidy`、`make lint-arch` 通过。进入 `services/ota` 执行 `GOWORK=off go mod tidy -diff` 与 `GOWORK=off go test -race -shuffle=on -count=1 ./...` 通过。
- `go test -race -shuffle=on -count=1 -cover ./api ./services/ota/...` 通过，OTA 传输层覆盖率为 100%。`golangci-lint run --allow-parallel-runners ./api/... ./services/ota/...` 零告警。
- 合并 JB-1、DO-1 和 OT-2 的契约与协议文件后，`go test -race -count=1 -shuffle=on ./test/interop` 通过。使用设备协议的公开整包向量验证下行报文、固件签名和执行回报，测试随 OT-2 登记。
- `scripts/check-change-record.sh --names`、`npx --offline --yes markdownlint-cli2@0.24.0 docs/0276-p4-ota-contracts.md`、`git diff --check` 通过。对 OTA 契约、样例、服务及互通测试运行 `gitleaks dir`，未发现密钥泄露。

### 2.4 遗留问题与后续事项

OT-4 负责服务装配、错误模板注册、审计落库和运行配置，OT-5 与 OT-7 分别实现升级包管理与逐台放行。本次不启用新路由或签名密钥。
