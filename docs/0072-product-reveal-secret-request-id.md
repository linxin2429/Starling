# 0072 product：RevealProductSecret 请求补充 request_id

| 项目 | 内容 |
|---|---|
| 编号 | 0072 |
| 日期 | 2026-12-12 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [0057](0057-device-design-and-contracts.md) 第 2.4 节（device 设计第 2 轮评审 API-R2-5）；[api-design](standards/api-design.md) API-80；product 设计第 9.1 节 |

## 一、计划

### 1.1 背景与目标

device 设计第 2 轮评审 API-R2-5 发现 product 的 `RevealProductSecret` 请求没有 API-80 要求的 `request_id`：查看密钥每次都写一条审计，属于有副作用的自定义方法。0057 第 2.4 节把它登记为 product 的后续事项。product 其他有副作用的方法都已带 `request_id`，约定为「只接受、不去重」（product 设计第 9.1 节）。

目标：以兼容新增的方式给 `RevealProductSecretRequest` 补上 OPTIONAL 的 `request_id`，与 product 其他方法及 device 的 `RevealDeviceSecret` 写法一致。

### 1.2 范围

- 做：
  - `api/proto/iot/product/v1/product_service.proto`：`RevealProductSecretRequest` 新增 `string request_id = 2`（`field_behavior` OPTIONAL、`field_info.format` UUID4、`string.uuid` 校验、`IGNORE_IF_ZERO_VALUE`），注释写明重复提交的后果（每次查看都再写一条审计并返回同一明文）。
  - 重新生成 `api/gen/go` 与 `api/gen/openapi`。
  - product 服务端：`request_id` 只接受、不去重，服务端没有针对该字段的统一处理（审计与日志中的请求 ID 取自 gRPC 元数据，不取 proto 字段），不改业务代码；在集成测试中覆盖带 `request_id` 的查看、同一 `request_id` 重复提交再写一条审计、非法 `request_id` 被 protovalidate 拒绝。
  - 文档：同步 `docs/design/product.md` 中描述 `request_id` 覆盖范围的文字（如需要）；`docs/design/device.md` 中「product 的 `RevealProductSecret` 缺少 `request_id`」一句随之删除。
- 不做：
  - 不引入 `request_id` 去重。
  - 不改 apigw（apigw 不依赖该请求的字段；不可回放集合不变）。
  - 不修改 0057 等历史改动记录。

### 1.3 方案要点

- 字段编号取 2（当前只有 `name = 1`），新增 OPTIONAL 字段属于兼容变更，`buf breaking` 应通过。
- 注释与 device `RevealDeviceSecret` 一致：「product 只接受、不去重（设计文档第 9.1 节）；重复提交再写一条审计并返回同一明文」。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | product（只有生成代码与测试变化） |
| API / proto | `RevealProductSecretRequest` 新增 OPTIONAL 字段 `request_id`，向后兼容；REST 请求体可带 `requestId` |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

新增可选字段，旧客户端不受影响。携带非法格式 `request_id` 的请求会被拒绝（INVALID_ARGUMENT），与其他方法一致。回滚即回退本次提交。

### 1.6 验证方式

- `make proto` 连续执行两次，第二次无差异；`make lint-proto`、`make lint-breaking` 通过。
- `cd api && go test ./...` 通过。
- `cd services/product && go test -race ./...` 与 `go test -race -tags integration ./...` 通过。
- product 模块 golangci-lint 零告警；`make docs-lint` 通过。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0072-product-reveal-secret-request-id.md` | 本记录 |
| 修改 | `api/proto/iot/product/v1/product_service.proto` | `RevealProductSecretRequest` 新增 OPTIONAL 的 `request_id = 2`，注释写明重复提交再写一条审计并返回同一明文 |
| 修改 | `api/gen/go/iot/product/v1/product_service.pb.go` | 生成代码 |
| 修改 | `api/gen/openapi/iot/product/v1/product_service.swagger.json` | 生成的 OpenAPI，请求体新增 `requestId`（UUID4） |
| 修改 | `services/product/internal/service/product_service.go` | `RevealProductSecret` 的文档注释注明 `request_id` 只接受、不去重（与其他方法一致，无逻辑变化） |
| 修改 | `services/product/server/register_product_integration_test.go` | `TestCategoryAndProductFlow`：同一 `request_id` 连续查看两次都成功并返回同一明文、非法 `request_id` 返回 INVALID_ARGUMENT；`secret_revealed` 审计计数由 2 改为 4 |
| 修改 | `docs/design/product.md` | 第 9.1 节「绕过 apigw 的重复提交」举例加入查看密钥（再写一条审计） |
| 修改 | `docs/design/device.md` | 第 9.7 节删除「product 的 `RevealProductSecret` 缺少 `request_id`」一句 |

### 2.2 与计划的偏差

无。product 设计第 9 节「Create 与有副作用的自定义方法带 `request_id`」的总述无需修改，补上字段后已与实现一致。apigw 只在 `backends_test.go`（不可回放方法集合）与 `register_docs_test.go`（安全方案）中按方法名引用 `RevealProductSecret`，不依赖请求字段，无需修改。

本轮评审没有发现问题（评审发现为空），无需修复。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `make proto`（连续两次） | 通过；两次之间 `git diff` 完全相同 |
| `make lint-proto` | 通过 |
| `make lint-breaking` | 通过；另以反方向（main 为输入、本分支为基线）执行 `buf breaking`，报告「删除了字段 request_id」，确认基线读取有效 |
| `cd api && go test ./...` | 通过 |
| `cd services/product && go test -race ./...` | 通过 |
| `cd services/product && go test -race -tags integration ./...` | 通过（`TestCategoryAndProductFlow` 单独 `-count=1 -v` 复跑通过） |
| `golangci-lint run ./...`（product、api，含 `--build-tags integration`） | 0 issues |
| `make docs-lint` | 通过 |
| `make test-integration`（`services/product`、`services/apigw`） | 通过（product 6 个包、apigw 5 个包全部 ok） |
| `make ci` | 通过：golangci-lint 各模块 0 issues、架构约束与 actionlint 通过、markdownlint 0 issues、Mermaid 293 个图校验通过、`-race` 单测全部 ok、脚本测试 17 项通过、覆盖率门禁达标、变更行无可统计语句（只改注释与生成代码）、gitleaks 无泄漏 |
| 移到 main `8f62c52`（device T2 合入，无冲突）后：`make ci` | 通过（退出码 0；变更行无可统计语句） |

### 2.4 遗留问题与后续事项

无。
