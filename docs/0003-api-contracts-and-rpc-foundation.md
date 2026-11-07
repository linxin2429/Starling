# 0003 API 契约与 RPC 基础：buf 生成链、公共/事件 proto、错误码插件、grpcx、httpx

| 项目 | 内容 |
|---|---|
| 编号 | 0003 |
| 日期 | 2026-11-07 |
| 阶段 | P0 工程基座 |
| 状态 | 已完成 |
| 关联 | 设计文档 §5.4、§5.10、§7.3；ADR-0018（grpc-gateway 与 AIP）；0002 |

## 一、计划

### 1.1 背景与目标

服务之间用 gRPC 通信，北向流量经 apigw 转成 REST。权限码以 proto option 声明，各服务拦截器统一鉴权，错误统一采用 AIP-193 模型。这些都依赖一套统一的契约和 RPC 骨架。本次要建立：

1. **api 模块的 buf 生成链**：lint、breaking、format 检查，以及 Go / gRPC / gateway / OpenAPI / 错误码代码生成。
2. **公共 proto**：鉴权与审计注解、错误码注解、分页、通用类型。
3. **事件契约 proto**：上行信封、下行消息、投递回执、设备事件、领域事件。
4. **自研插件 `protoc-gen-go-errors`**：为错误枚举生成 `Reason()` / `Code()` 方法。
5. **`pkg/grpcx`**：服务端拦截器链、客户端、errorx 与 status 的互转、health 服务。
6. **`pkg/httpx`**：HTTP 服务组件、中间件、统一错误响应、grpc-gateway 选项。

### 1.2 范围

- **做**：上述 6 项，以及对应的单元测试。
- **不做**：
  - 各业务服务的 proto（随各自的服务实现）。
  - apigw 的路由聚合与 AK/SK 认证（放在 P1 的 apigw 记录里）。
  - principal 令牌的签发与校验算法（放在安全基础库记录里；本次只在 grpcx 中定义可注入的接口）。

### 1.3 方案要点

**模块依赖不能成环**

- 生成的错误辅助代码只依赖标准库：插件给错误枚举生成 `Reason()` 方法（去掉 buf lint 要求的枚举名前缀，例如 `DEVICE_ERROR_REASON_DEVICE_NOT_FOUND` → `DEVICE_NOT_FOUND`）和 `Code()` 方法（取 google.rpc.Code 的数值）。
- `errorx` 通过接口 `interface{ Reason() string; Code() int32 }` 接收这些枚举，例如 `errorx.FromReason(devicev1.DeviceErrorReason_..., "设备不存在")`。
- 这样 api 模块不依赖 pkg，依赖矩阵保持不变。

**生成链**

```mermaid
flowchart LR
  P["api/proto/iot/**.proto"] --> B["buf generate<br/>（本地插件 .cache/tools/bin）"]
  B --> G1["*.pb.go"]
  B --> G2["*_grpc.pb.go"]
  B --> G3["*.pb.gw.go"]
  B --> G4["*_errors.pb.go<br/>protoc-gen-go-errors"]
  B --> G5["gen/openapi/*.swagger.json"]
  G1 & G2 & G3 & G4 --> M["api 模块（gen/go，入库）"]
```

**gRPC 服务端拦截器链**（按执行顺序）

```mermaid
flowchart LR
  R["recovery"] --> O["OTel stats handler"] --> MT["metrics<br/>（RED）"] --> L["日志 + request_id"] --> PR["principal 提取<br/>（内部令牌校验）"] --> AZ["鉴权<br/>读取方法 option"] --> V["protovalidate"] --> H["handler"]
  H -.->|errorx| E["错误映射<br/>status + ErrorInfo + LocalizedMessage"]
```

- **鉴权**：通过 protoreflect 读取方法上的 `(iot.common.v1.auth)` 注解。
  - `allow_anonymous=true` 的方法跳过认证。
  - 其余方法必须携带合法的 principal，并具备 `permission` 所声明的权限（`Authorizer` 可注入）。
  - 未声明注解的方法一律拒绝（安全默认），除非在服务端配置中显式列入白名单（如 grpc.health）。
- **错误映射**：
  - errorx 错误会转换为 gRPC status，附带 `ErrorInfo`（reason / domain / metadata）和按请求语言本地化的 `LocalizedMessage`。
  - 客户端拦截器把收到的 status 还原为 errorx。
- **负载均衡**：服务端设置 `MaxConnectionAge`，客户端使用 `round_robin` 加 headless DNS（ADR-0002 / 设计文档 §5）。

**HTTP 错误体**：`{code, reason, message, requestId, details}`。其中 code 为 HTTP 状态码，message 已按 `Accept-Language` 本地化。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 后续所有服务都用 grpcx / httpx 启动 RPC 与 HTTP |
| API / proto | 新增 `iot.common.v1`、`iot.event.v1` 两个包，以及 buf 配置 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 新增 `iot.event.v1`：信封、设备事件、领域事件，作为后续兼容演进的基线 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

- **风险**：buf 远程依赖（BSR）需要网络。
- **应对**：执行 `buf dep update` 后 `buf.lock` 固定版本；首次拉取后由本地缓存复用。
- **回滚**：新增内容，可直接删除。

### 1.6 验证方式

- `make proto` 生成成功；`make lint-proto` 通过，包括 buf lint 和 format。
- 插件单测（golden 文件对比）。
- grpcx 测试：用 bufconn 起测试服务，验证拦截器链：
  - 鉴权：缺少 principal 返回 401，权限不足返回 403，public 方法放行；
  - protovalidate 拦截非法参数；
  - 错误在服务端与客户端之间往返转换，ErrorInfo 字段完整；
  - panic 被 recovery 拦截。
- httpx 测试：中间件、错误响应、gateway 错误处理。
- `make lint`、`make test`、`make cover-check` 通过。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `api/buf.yaml`、`api/buf.lock`、`api/buf.gen.yaml` | buf v2 模块。lint 规则为 STANDARD + COMMENTS，breaking 规则为 FILE。依赖 googleapis / protovalidate / grpc-gateway（锁定 commit）。本地插件生成 go / grpc / gateway / errors / openapiv2 代码 |
| 新增 | `api/api-linter.yaml` | Google AIP 检查配置，关闭的规则及原因均写在注释中 |
| 新增 | `api/proto/iot/common/v1/{annotations,errors,types}.proto` | `AuthRule` 方法注解（permission / allow_anonymous / audit / principal_types / internal）、错误码注解（枚举 51001、枚举值 51002）、`PrincipalType`、通用错误原因、`GeoLocation`（WGS84 / GCJ02 / BD09） |
| 新增 | `api/proto/iot/event/v1/{envelope,device_event,domain_event}.proto` | `UplinkEnvelope` / `DownlinkMessage` / `DeliveryAck` / `DeviceEvent`（属性、事件、连接状态、指令应答）/ `DomainEvent` |
| 新增 | `api/proto/iot/testing/v1/echo.proto` | 框架测试专用的 `EchoService`，覆盖需权限 / 匿名 / 仅内部 / 未声明 / 失败五种方法 |
| 新增 | `api/gen/go/**`、`api/gen/openapi/**` | 生成代码，入库 |
| 新增 | `tools/cmd/protoc-gen-go-errors/` | 错误码插件：生成 `Reason()`（去掉枚举前缀）和 `Code()`；从未知字段解析选项。附 4 个测试 |
| 新增 | `pkg/principal/` | 调用主体模型（类型、租户、角色、数据权限、会话、权限版本）及其在 context 中的传递 |
| 新增 | `pkg/grpcx/` | 服务端：拦截器链（recovery → metrics → 访问日志 → 错误映射 → 认证鉴权 → protovalidate）、health 服务、`MaxConnectionAge`、优雅停止。客户端：round_robin、UNAVAILABLE 重试、默认超时、令牌与请求 ID 透传、status 还原为 errorx。另有 `ToStatus` / `FromError` / `FromGRPCCode` |
| 新增 | `pkg/httpx/` | HTTP 服务组件；中间件（RequestID / Recover / AccessLog / Metrics / Tracing / BodyLimit / SecurityHeaders / CORS）；统一错误体 `ErrorWriter`；grpc-gateway 选项（错误处理、protojson、**请求头白名单**、路由模板回填） |
| 修改 | `pkg/errorx/errorx.go` | 新增 `ReasonCoder`、`FromReason`、`IsReasonOf`，用于接收生成的错误枚举 |
| 修改 | `pkg/go.mod`、`pkg/go.sum` | 引入 api 模块（replace ../api）、grpc 1.85、go-grpc-middleware v2 / prometheus provider、otelgrpc / otelhttp 0.72、protovalidate 1.4、genproto rpc、grpc-gateway v2.33 |
| 修改 | `Makefile` | `lint-proto` 接入 api-linter；新增 `check-generated`（生成代码漂移检查）；`test` 纳入 tools 模块 |
| 新增 | `tools/cmd/{archcheck,covercheck}/main_test.go` | 补齐 0001 中门禁工具的测试 |

### 2.2 与计划的偏差

- **AIP 合规调整**：接入 api-linter 后，按 AIP 调整了命名：
  - 时间字段统一用 `*_time`（AIP-142）；
  - 匿名标记从 `public` 改为 `allow_anonymous`（避开保留字）；
  - 状态枚举改为 `ConnectivityState` / `DeliveryResult`（AIP-216）；
  - `identifier` 改为 `property_id` / `event_id`；
  - 应答中的 `request_id` 改为 `device_message_id`；
  - `Actor.name` 改为 `display_name`；
  - 文件内统一为消息在前、枚举在后。
- **关闭的 api-linter 规则**（理由已写入 `api-linter.yaml`）：Java 相关选项、`_name` 后缀（`device_name` 为领域术语）、DomainEvent 的 `Any` 载荷（就近关闭）。
- **新增 `iot.testing.v1.EchoService`**：计划中没有这一项，加上它是为了用真实的 proto 注解测试鉴权链路。api-linter 已对其整体关闭。
- **新增 `pkg/principal`**：计划中没有这一项，目的是让 grpcx 与后续的 authn 解耦。
- **交叉审查后的修正**（规范子代理审查发现）：
  - 网关在方法不允许时返回 405（原为 501）；
  - `AccessLog` 增加成功请求的日志级别参数（apigw 用 Info），4xx 改记 Warn；
  - buf 排除 `RPC_REQUEST_RESPONSE_UNIQUE`、`RPC_RESPONSE_STANDARD_NAME`，并允许 Delete 返回 Empty（AIP-131/133/134/135）；
  - api-linter 关闭 `core::0133::request-id-field`（ID 由服务端生成）。
- **修复了测试中发现的三处缺陷**：
  1. 插件中 `codeNames` 映射被注释误伤；
  2. recovery 位于拦截器最外层，返回的错误未经映射；
  3. gRPC 要求重试次数 ≥ 2，`MaxAttempts < 2` 时现改为不生成重试策略。

### 2.3 验证结果

- `make proto` 生成成功；`make lint-proto` 通过（buf lint / format / api-linter 均为 0 问题）。
- `make lint`：全部模块 0 issues，`lint-arch` 通过。
- 测试覆盖率：

  | 包 / 工具 | 覆盖率 |
  |---|---|
  | `pkg/grpcx` | 88.3% |
  | `pkg/httpx` | 92.5% |
  | `pkg/principal` | 100% |
  | `pkg/errorx` | 100% |
  | `protoc-gen-go-errors` | 91.9% |
  | `archcheck` | 83.8% |
  | `covercheck` | 78.3% |

- 关键用例：
  - 缺少或无效凭据 → 401；
  - 权限不足、用户调用内部接口、方法未声明规则 → 403；
  - 匿名方法会忽略无效凭据；
  - 参数校验失败 → 400，并带 BadRequest 字段违例；
  - 本地化消息正确；
  - 内部错误不泄露 `10.0.0.1` 这类细节；
  - panic 被恢复为 500；
  - 网关会丢弃伪造的 `Grpc-Metadata-X-Iot-Principal` 头；
  - 路由不存在 → 404 `ROUTE_NOT_FOUND`。

### 2.4 遗留问题与后续事项

- principal 令牌的签发与校验（`TokenVerifier` / `TokenSource` 的实现）放在安全基础库的记录中。
- apigw 的 OpenAPI 聚合、Swagger UI 和 AK/SK 认证放在 P1。
- `check-generated` 需要在提交后由 CI 执行；本地已确认重新生成后与工作区一致。
