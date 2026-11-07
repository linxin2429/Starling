---
status: 已接受
date: 2026-11-07
decision-makers: 仓库所有者 + 架构组
---

# ADR-0018 grpc-gateway 与 Google AIP

## 背景与问题

19 个服务之间需要类型安全、高性能的 RPC；北向的控制台、开放 API 和第三方系统需要 REST / JSON 接口和 OpenAPI 文档（设计文档 §2 apigw）。设计文档 §1 的架构原则 1 是「契约先行：proto 和事件 schema 是唯一事实来源」。在 19 个服务的规模下，资源命名、分页、更新语义、错误格式、幂等、长任务都必须统一，否则接口风格会迅速发散。此外，权限码要声明在契约上，向后兼容要能自动检查。

问题：服务间 RPC 与北向 REST 采用什么技术和设计规范，才能只维护一份契约，并保证风格一致、兼容可控？

## 决策驱动因素

- 唯一事实来源：proto 同时生成 gRPC 服务端与客户端、REST 网关、OpenAPI 文档和校验代码。
- 北向易用：资源化的 REST / JSON 接口，符合第三方的使用习惯。
- 风格一致：有成熟、成文的 API 设计规范，并且有 lint 工具辅助检查。
- 兼容可控：破坏性变更能被 CI 自动发现。
- 校验内置：参数校验规则声明在契约中，各服务统一执行。
- 统一的网关能力：认证、限流、幂等、i18n、访问日志集中在一处。

## 备选方案

- 服务间 gRPC + apigw 使用 grpc-gateway v2 转码 + Google AIP 设计规范
- Connect-RPC
- 手写 REST 框架 + 另写 gRPC
- Envoy gRPC-JSON 转码
- OpenAPI 优先（oapi-codegen），内部另用 gRPC

## 决策结果

选择：「服务间 gRPC + apigw 使用 grpc-gateway v2 转码 + Google AIP 设计规范」，因为它只需要维护一份 proto 契约，就能同时得到 gRPC、REST、OpenAPI 与校验；Google AIP 提供成文的资源化设计规范，buf、api-linter 能自动执行检查。

落地约定（详见 [API 设计规范](../standards/api-design.md)、[错误码规范](../standards/error-codes.md)）：

1. **传输分工**：
   - 服务只暴露 gRPC。
   - apigw 用 grpc-gateway v2 根据 `google.api.http` 注解把 REST 转码为 gRPC。
   - apigw 同时负责 JWT / AK-SK 认证、分层限流、幂等、i18n（中 / 英）、访问日志、CORS、OpenAPI 聚合与 Swagger UI。
2. **契约组织**：
   - proto 位于 `api/proto/iot/<domain>/v1`，包名 `iot.<domain>.v1`。
   - Go 生成代码位于 `api/gen/go/iot/<domain>/v1`，OpenAPI v2 文档由 protoc-gen-openapiv2 生成到 `api/gen/openapi`。
   - 生成代码入库，CI 做漂移检查。
3. **AIP 落地**：
   - 资源路径 `/api/v1/{复数}/{id}`：资源消息用 AIP-122 的 `name` 字段保存资源名 `{集合}/{id}`（HTTP 映射写作 `/api/v1/{name=devices/*}`），`{id}` 为服务端生成的 UUIDv7；标准方法为 Get / List / Create / Update / Delete；自定义方法用 `:verb`，批量用 `:batchXxx`。
   - 更新用 PATCH + `field_mask`，并用 etag 做乐观锁。
   - 长任务立即返回可查询的任务资源：面向设备群的批量操作返回 command 服务 Jobs 引擎的 Job，其他长任务（导入、导出、重放）返回所属服务的 `<动作>Tasks` 资源；不使用 `google.longrunning.Operation`（其 `Any` 结果不利于客户端，且需要跨服务统一的 Operations 路由）。
   - 幂等使用 `request_id` 字段或 `Idempotency-Key` 请求头。
   - 分页：遵循 AIP-158，`page_size` 上限 500；管理列表另外支持按页码跳转（AIP-158 的 `skip`，页码 = skip / page_size + 1）并返回 `total_size`；日志和时序只用 `page_token` 游标。
4. **JSON 约定**：字段为 lowerCamelCase；int64 与枚举输出为字符串；枚举以 `*_UNSPECIFIED = 0` 开头；时间用 RFC3339，时序点用毫秒时间戳。
5. **校验与权限**：
   - 用 protovalidate 在 proto 中声明校验规则，服务端拦截器统一执行。
   - 每个 RPC 都通过 `api/proto/iot/common/v1/annotations.proto` 中的 option 声明权限码 `{模块}:{资源}:{动作}`，每个服务的拦截器统一校验（零信任）。
6. **错误（AIP-193）**：
   - gRPC 返回 status + ErrorInfo（reason、domain、metadata）。
   - HTTP 统一返回 `{code, reason, message, requestId, details}`，其中 `code` 为 HTTP 状态码，`message` 按 `Accept-Language` 本地化。
   - reason 定义在各领域的 `errors.proto` 错误原因枚举中，由自研 protoc-gen-go-errors 为枚举生成 `Reason()`、`Code()` 方法（只依赖标准库），`pkg/errorx` 通过接口接收。
7. **门禁**：
   - `make lint-proto`：buf lint（STANDARD + COMMENTS 规则集，排除与 AIP 冲突的 `RPC_REQUEST_RESPONSE_UNIQUE`、`RPC_RESPONSE_STANDARD_NAME` 两条，使 Get / Update 可以直接返回资源、Delete 返回 `Empty`）、buf format 与 api-linter（检查 AIP 规则）。
   - `make lint-breaking`：buf breaking，与 main 分支对比；`make check-generated`：生成代码漂移检查。

一次北向请求的处理过程：

```mermaid
sequenceDiagram
  participant C as 客户端
  participant G as apigw（grpc-gateway）
  participant S as device 服务
  C->>G: PATCH /api/v1/devices/{id}（body + updateMask）
  G->>G: 认证 JWT / AK-SK，限流，幂等检查
  G->>S: gRPC UpdateDevice（metadata 携带 principal、traceparent、accept-language）
  S->>S: 拦截器校验权限码与 protovalidate 规则
  alt 成功
    S-->>G: Device
    G-->>C: 200 JSON（lowerCamelCase，int64 为字符串）
  else 失败
    S-->>G: status + ErrorInfo（reason）
    G-->>C: 4xx / 5xx 错误体 code、reason、message、requestId、details
  end
```

### 影响

**正面**

- 一份 proto 生成服务端、客户端、REST 网关、OpenAPI 与校验代码，接口与文档不会脱节。
- AIP 让 19 个服务的接口风格一致，api-linter 与 buf lint 自动执行大部分规则。
- buf breaking 在 CI 中拦截破坏性变更，保护已发布的客户端。
- 鉴权、限流、幂等、i18n 集中在 apigw；服务内的拦截器再做一层零信任校验。

**负面**

- protoc-gen-openapiv2 只能输出 OpenAPI v2（Swagger 2.0），表达能力有限（例如没有 `oneOf`）。如果需要 OpenAPI 3，后续再评估转换工具。
- AIP 规则多，需要评审纪律；部分规则需要按平台情况豁免，豁免要写明理由。
- apigw 多一跳网络与转码开销。
- grpc-gateway 对流式接口支持有限。实时推送由 push 服务通过 WebSocket / SSE 单独提供。
- 修改 proto 后必须重新生成代码并提交，CI 做漂移检查。

### 确认方式

- `make lint-proto`、`make lint-breaking` 通过；CI 中 api-linter 与生成代码漂移检查通过（设计文档 §7.8）。
- CI 校验每个 RPC 都声明了权限码（设计文档 §5.10）。
- e2e 测试通过 REST 客户端覆盖主要资源（设计文档 §11）。

## 各方案优缺点

### gRPC + grpc-gateway v2 + Google AIP（选中）

- 优点：单一契约、风格统一、工具链成熟、兼容检查自动化。
- 缺点：只能生成 OpenAPI v2；多一跳网关；AIP 需要纪律。

### Connect-RPC

- 优点：同一套 handler 同时支持 gRPC、gRPC-Web 和 Connect 协议，对浏览器友好，生态现代。
- 缺点：URL 形如 `/包名.服务/方法`，是 RPC 风格，不是资源化的 REST；第三方系统更习惯 REST 与 OpenAPI。
- 否决理由：北向需要资源化 REST。服务间通信需要时可以再评估。

### 手写 REST 框架 + 另写 gRPC

- 优点：REST 接口可以完全自由设计。
- 缺点：REST 与 gRPC 两套事实来源，接口、校验与文档容易漂移；重复劳动。
- 否决理由：违背契约先行原则。

### Envoy gRPC-JSON 转码

- 优点：网关层不需要写代码。
- 缺点：多一套基础设施；认证、幂等、i18n、访问日志的逻辑会分散在 Envoy 过滤器与 Go 代码之间；本地开发和 allinone 场景更复杂。
- 否决理由：网关能力难以统一实现和测试。

### OpenAPI 优先，内部另用 gRPC

- 优点：REST 体验原生，OpenAPI 3 的表达能力更强。
- 缺点：内部 gRPC 契约仍然需要 proto，形成两种 IDL；代码生成质量参差不齐。
- 否决理由：双重事实来源。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §1、§2、§4、§5.10、§7.3、§7.8
- 仓库约定：[AGENTS.md](../../AGENTS.md) §6（API 规范要点）
- 规范：[API 设计规范](../standards/api-design.md)、[错误码规范](../standards/error-codes.md)、[安全规范](../standards/security.md)
- 相关 ADR：[ADR-0002 微服务架构与多模块工作区](0002-microservices-in-multi-module-workspace.md)、[ADR-0010 UUIDv7 标识符](0010-uuidv7-identifiers.md)、[ADR-0008 存储提交点与幂等](0008-storage-commit-points-and-idempotency.md)
- 改动记录：[0001 仓库初始化](../0001-bootstrap-repo-and-standards.md)
- Google AIP：<https://google.aip.dev/>
