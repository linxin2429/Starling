# 错误码规范

| 项目 | 内容 |
|---|---|
| 适用范围 | gRPC 与北向 REST API 返回的全部错误；服务内部的领域错误；跨服务调用的错误传递 |
| 依据 | AGENTS.md §5、§6；设计文档 §7.3；Google AIP-193（Errors）；`google.rpc.Code`、`google.rpc.error_details`；改动记录 0002（`pkg/errorx`）、0003（错误码插件、`pkg/grpcx`、`pkg/httpx`） |
| 门禁 | `make lint-proto`（buf lint + api-linter + errcodes：reason 格式、全局唯一、错误码文档一致）、`make check-generated`、错误一致性单测、代码评审 |
| 相关 | [API 设计规范](api-design.md)、[Go 编码规范](go-coding.md)、[日志规范](logging.md)、[ADR-0018 grpc-gateway 与 Google AIP](../adr/0018-grpc-gateway-and-google-aip.md) |

## 1. 错误模型

平台采用 AIP-193 的错误模型：**错误类别（code）** 决定 gRPC 状态码、HTTP 状态码和重试策略；**reason** 是机器可读的细分原因，客户端据此分支处理；**message** 是给人看的本地化说明。

| 位置 | 表示 | 实现 |
|---|---|---|
| 服务内部（biz、data、service） | `*errorx.Error`：Code + Reason + Message + Metadata + Cause；不可变值，`WithXxx` 返回副本；不依赖 gRPC，biz 可以直接使用 | `pkg/errorx` |
| gRPC | `google.rpc.Status`：`code` + 本地化的 `message` + `details`（`ErrorInfo`、`LocalizedMessage`，有字段违规时加 `BadRequest`） | `pkg/grpcx` 的服务端拦截器（`ToStatus`）与客户端拦截器（`FromError`） |
| 北向 REST | HTTP 状态码 + JSON 错误体 `{code, reason, message, requestId, details}` | `pkg/httpx` 的 `ErrorWriter` 与 grpc-gateway 错误处理器 |

- 服务端拦截器把 handler 返回的错误转换为 status；客户端拦截器把收到的 status 还原为 `*errorx.Error`（读取 `ErrorInfo` 的 reason 与 metadata），因此调用方用同一套方法判断本地错误和远端错误。
- `ErrorInfo.domain` 为 `<服务名>.iot`（如 `device.iot`），由各服务装配 `grpcx.ServerDeps.Domain` 时设置。reason 在全平台唯一，domain 只用于标识来源。

```mermaid
sequenceDiagram
  participant C as REST 客户端
  participant G as apigw（grpc-gateway）
  participant S as service 层
  participant B as biz 层
  participant D as data 层
  C->>G: GET /api/v1/devices/{id}（Accept-Language）
  G->>S: gRPC GetDevice（metadata accept-language）
  S->>B: Get(ctx, id)
  B->>D: repo.Get
  D-->>B: ErrDeviceNotFound（由 gorm.ErrRecordNotFound 翻译）
  B-->>S: 原样返回
  S-->>G: grpcx 拦截器转换为 status NOT_FOUND + ErrorInfo + LocalizedMessage
  G-->>C: HTTP 404 + 错误体 code reason message requestId details
```

## 2. 错误类别的选择

只使用 `google.rpc.Code` 定义的规范类别（`pkg/errorx` 的 `Code` 与之一一对应，并为每个类别提供构造函数，如 `errorx.NotFound`、`errorx.Aborted`），禁止自造数字码。

| code | errorx 构造函数 | 何时使用 | 不要用于 |
|---|---|---|---|
| `INVALID_ARGUMENT` | `InvalidArgument` | 请求本身不合法，与系统状态无关：字段格式、取值范围、必填缺失、filter 语法错误 | 由当前状态导致的拒绝（用 `FAILED_PRECONDITION`） |
| `FAILED_PRECONDITION` | `FailedPrecondition` | 请求合法，但系统当前状态不允许：设备已禁用、物模型未发布、套餐不支持该功能 | 并发冲突（用 `ABORTED`） |
| `OUT_OF_RANGE` | `OutOfRange` | 超出有效范围且客户端可以通过迭代发现：查询时间窗超过保留期、分页越界 | 一般性参数错误 |
| `NOT_FOUND` | `NotFound` | 资源不存在，**或调用方无权知道它存在**（BOLA 场景统一返回 NOT_FOUND，防止枚举） | — |
| `ALREADY_EXISTS` | `AlreadyExists` | 创建的资源已存在（唯一键冲突） | — |
| `ABORTED` | `Aborted` | 并发冲突：etag 不匹配、乐观锁失败、同一幂等键的请求仍在处理 | — |
| `PERMISSION_DENIED` | `PermissionDenied` | 已认证但缺少权限码；调用主体类型不被允许；调用仅限内部的接口 | 未认证（用 `UNAUTHENTICATED`） |
| `UNAUTHENTICATED` | `Unauthenticated` | 未提供凭证、凭证无效或过期 | — |
| `RESOURCE_EXHAUSTED` | `ResourceExhausted` | 限流、配额耗尽、队列已满 | — |
| `CANCELLED` | `Canceled` | 调用方取消了请求 | — |
| `DEADLINE_EXCEEDED` | `DeadlineExceeded` | 在截止时间内未完成 | — |
| `UNAVAILABLE` | `Unavailable` | 暂时不可用，可以退避重试：依赖不可达、节点摘流、过载保护 | — |
| `UNIMPLEMENTED` | `Unimplemented` | 方法未实现或当前部署未启用 | — |
| `INTERNAL` | `Internal` | 不变量被破坏、未预期的错误 | 可以归类的任何错误 |
| `DATA_LOSS` | `DataLoss` | 不可恢复的数据丢失或损坏 | — |
| `UNKNOWN` | — | 禁止主动使用；只在无法归类的外部错误转换时出现 | — |

## 3. 错误类别与 HTTP 状态映射

映射由 `errorx.Code.HTTPStatus()` 实现，与 `google.rpc.Code` 的官方定义一致；各服务不得自行设置 HTTP 状态。唯一例外是带 `(iot.common.v1.http_status)` 标注的 HTTP 入口传输类 reason（见本节末表），由 `pkg/httpx.ErrorWriter` 按标注输出。

| code | 数值 | HTTP 状态 | 客户端是否可重试 |
|---|---|---|---|
| `OK` | 0 | 200 | — |
| `CANCELLED` | 1 | 499 | 否（调用方主动取消） |
| `UNKNOWN` | 2 | 500 | 否 |
| `INVALID_ARGUMENT` | 3 | 400 | 否，修正请求后再发 |
| `DEADLINE_EXCEEDED` | 4 | 504 | 仅幂等请求，退避重试 |
| `NOT_FOUND` | 5 | 404 | 否 |
| `ALREADY_EXISTS` | 6 | 409 | 否 |
| `PERMISSION_DENIED` | 7 | 403 | 否 |
| `RESOURCE_EXHAUSTED` | 8 | 429 | 是，按 `Retry-After` 等待后重试 |
| `FAILED_PRECONDITION` | 9 | 400 | 否，先改变系统状态 |
| `ABORTED` | 10 | 409 | 是，在更高层级重试（重新读取资源、带新的 etag） |
| `OUT_OF_RANGE` | 11 | 400 | 否 |
| `UNIMPLEMENTED` | 12 | 501 | 否 |
| `INTERNAL` | 13 | 500 | 否（可联系支持并提供 requestId） |
| `UNAVAILABLE` | 14 | 503 | 是，指数退避 + 抖动 |
| `DATA_LOSS` | 15 | 500 | 否 |
| `UNAUTHENTICATED` | 16 | 401 | 刷新凭证后重试 |

网关（grpc-gateway 路由层与 HTTP 入口中间件）在请求到达后端之前产生的错误，reason 登记在 `iot.common.v1.CommonErrorReason`；其中两项没有对应的 gRPC 状态码，通过 proto 注解 `(iot.common.v1.http_status)` 声明固定状态码，`pkg/httpx.ErrorWriter` 与错误码文档生成器（`tools/cmd/errcodes`）都按此输出，不按类别映射。新增此类 reason 需经评审：

| 场景 | code | reason | HTTP 状态 |
|---|---|---|---|
| 路由不存在 | `NOT_FOUND` | `ROUTE_NOT_FOUND` | 404 |
| 请求格式错误（JSON 无法解析等） | `INVALID_ARGUMENT` | `INVALID_ARGUMENT` | 400 |
| 方法不允许（含 form POST 到只有 GET 的路径） | `UNIMPLEMENTED` | `METHOD_NOT_ALLOWED` | 405（`http_status` 标注） |
| 请求体超过入口上限（SEC-62） | `INVALID_ARGUMENT` | `REQUEST_BODY_TOO_LARGE`（metadata `limit_bytes`） | 413（`http_status` 标注） |

apigw 自身判定产生的其他错误（会话吊销、需刷新、租户停用、代租户、AK/SK、限流、幂等）及客户端应采取的动作见 apigw 设计第 8.4 节。

## 4. reason 规范

- **ERR-01 必须**：reason 为 UPPER_SNAKE_CASE，匹配 `^[A-Z][A-Z0-9_]{1,61}[A-Z0-9]$`（不超过 63 个字符，AIP-193）。
- **ERR-02 必须**：reason **全平台唯一**。领域 reason 采用「对象 + 问题」格式：`DEVICE_NOT_FOUND`、`DEVICE_DISABLED`、`PRODUCT_TSL_INCOMPATIBLE`；只有 `CommonErrorReason` 中的公共 reason 使用通用名称（如 `NOT_FOUND`）。由自研工具 errcodes（`tools/cmd/errcodes`）从 buf 构建的描述集中收集全部错误枚举，跨 proto 包校验唯一性；`pkg/errorx` 内置的 `UNKNOWN`、`CANCELED` 视为保留字，也不得在 proto 中定义。
- **ERR-03 必须**：reason 是 API 契约的一部分，发布后不得改名、删除或改变对应的 code；不再使用时在 proto 中标记 `deprecated = true`。
- **ERR-04 禁止**：在 reason 中拼接动态内容（ID、数值）；动态信息放 metadata。
- **ERR-05 必须**：metadata 的 key 使用 snake_case（`device_id`、`limit`，与日志字段一致），值为字符串；不得包含密钥、口令、令牌等敏感信息；单个错误的 metadata 不超过 10 项。表示字段违规的 key 使用前缀 `field.`（见第 7 节）。
- **ERR-06 必须**：一个 reason 只对应一个 code。需要不同 code 时，定义不同的 reason。
- **ERR-07 必须**：枚举值选项 `(iot.common.v1.http_status)` 只允许用于 `iot.common.v1.CommonErrorReason` 中由 HTTP 入口产生、没有对应 gRPC 状态码的传输类 reason（第 3 节末表），取值限 400～599；其他用途一律禁止。errcodes 校验这两条规则。

### 4.1 公共 reason

公共 reason 定义在 `api/proto/iot/common/v1/errors.proto` 的 `CommonErrorReason` 枚举中，`pkg/errorx` 以常量（`errorx.ReasonNotFound` 等）提供同名字符串，供基础设施与各服务直接使用：

| reason | code | 常用场景 |
|---|---|---|
| `INVALID_ARGUMENT` | `INVALID_ARGUMENT` | protovalidate 校验失败（附字段违规）、请求格式错误、`update_mask` / `filter` / `page_token` 非法 |
| `UNAUTHENTICATED` | `UNAUTHENTICATED` | 缺少凭据、凭据无效或过期 |
| `PERMISSION_DENIED` | `PERMISSION_DENIED` | 缺少权限码、方法未声明访问规则、主体类型不被允许、用户调用了仅限内部的接口 |
| `NOT_FOUND` | `NOT_FOUND` | 通用的资源不存在（领域服务优先使用自己的 `XXX_NOT_FOUND`） |
| `ALREADY_EXISTS` | `ALREADY_EXISTS` | 通用的唯一键冲突 |
| `CONFLICT` | `ABORTED` | etag 或乐观锁版本不匹配、同一幂等键的请求仍在处理 |
| `PRECONDITION_FAILED` | `FAILED_PRECONDITION` | 通用的前置条件不满足 |
| `RATE_LIMITED` | `RESOURCE_EXHAUSTED` | 触发限流 |
| `QUOTA_EXCEEDED` | `RESOURCE_EXHAUSTED` | 租户配额耗尽 |
| `UNIMPLEMENTED` | `UNIMPLEMENTED` | 方法未实现或未启用 |
| `INTERNAL` | `INTERNAL` | 未预期的错误；非 errorx 错误到达边界时的兜底 |
| `UNAVAILABLE` | `UNAVAILABLE` | 依赖的服务或存储暂时不可用 |
| `TIMEOUT` | `DEADLINE_EXCEEDED` | 请求或下游调用超时 |
| `TENANT_MISMATCH` | `PERMISSION_DENIED` | 请求携带的租户上下文与调用主体不一致（如 `X-Tenant-Id` 与令牌中的租户冲突）；按 ID 访问其他租户的对象不使用它，而是返回 `NOT_FOUND`（见 [安全规范](security.md)） |
| `PURGE_NOT_FOUND` | `NOT_FOUND` | 编排方找不到清理记录，或目标租户与记录不符。参与方停止该次清理 |
| `PURGE_ROUND_MISMATCH` | `ABORTED` | 清理回执的轮次已变化。当前轮次见 metadata `round`，参与方须重新调用 `ResolvePurge` 核实 |

`pkg/errorx` 另有两个不在枚举中的常量：`CANCELED`（`errorx.From` 对 `context.Canceled` 的转换）与 `UNKNOWN`（无法识别的枚举值）。`errorx.From` 的兜底规则：`context.Canceled` → `CANCELED`，`context.DeadlineExceeded` → `TIMEOUT`，其他非 errorx 错误 → `INTERNAL`（原始错误只写入日志）。`grpcx.FromError` 对不带 ErrorInfo 的 `DeadlineExceeded` / `Canceled` status（调用方本地超时或取消）同样映射为 `TIMEOUT` / `CANCELED`（apigw 的 pkg 前置任务实现）。

## 5. 在 proto 中定义 reason

- **ERR-10 必须**：每个领域在 `api/proto/iot/<domain>/v1/errors.proto` 中定义一个错误原因枚举，命名为 `<Domain>ErrorReason`；按 buf `ENUM_VALUE_PREFIX` 规则，枚举值带 `<DOMAIN>_ERROR_REASON_` 前缀，生成的 `Reason()` 去掉前缀得到 reason 字符串。
- **ERR-11 必须**：枚举用 `option (iot.common.v1.error_default_code)` 声明默认类别（插件据此识别错误枚举），个别值用 `[(iot.common.v1.error_code) = …]` 覆盖。
- **ERR-12 必须**：每个枚举值的注释写明触发场景与会携带的 metadata key。

```proto
syntax = "proto3";

package iot.device.v1;

import "iot/common/v1/annotations.proto";

// DeviceErrorReason 是设备域的错误原因。
// 生成的 Reason() 去掉 DEVICE_ERROR_REASON_ 前缀，例如 DEVICE_NOT_FOUND。
enum DeviceErrorReason {
  option (iot.common.v1.error_default_code) = FAILED_PRECONDITION;

  // 未指定，禁止使用。
  DEVICE_ERROR_REASON_UNSPECIFIED = 0;
  // 设备不存在，或调用方无权访问该设备。
  DEVICE_ERROR_REASON_DEVICE_NOT_FOUND = 1 [(iot.common.v1.error_code) = NOT_FOUND];
  // 同一产品下设备名已存在。
  DEVICE_ERROR_REASON_DEVICE_NAME_DUPLICATED = 2 [(iot.common.v1.error_code) = ALREADY_EXISTS];
  // 设备已禁用，拒绝当前操作（使用枚举的默认类别 FAILED_PRECONDITION）。
  DEVICE_ERROR_REASON_DEVICE_DISABLED = 3;
}
```

以上示例已通过 buf lint（STANDARD + COMMENTS）与 api-linter。

### 5.1 错误码文档

[`docs/api/error-codes.md`](../api/error-codes.md) 是全平台 reason 的目录，**由工具生成，禁止手工修改**：

- `make proto`：`buf generate` 之后执行 `buf build` 得到描述集（含源码注释），再由 errcodes 校验 reason（ERR-01 格式、ERR-02 唯一、保留字），通过后按 proto 包与枚举分节生成文档：reason、错误类别、HTTP 状态、说明（取枚举值的前置注释，ERR-12）、是否废弃。
- `make lint-proto`（属于 `make ci`）：以 `-check` 模式运行 errcodes，reason 重复或文档与 proto 不一致时失败。
- `make check-generated`：重新生成后检查 `api/gen` 与错误码文档没有漂移。

```mermaid
flowchart LR
  proto["api/proto 错误枚举"] -->|"buf build"| set["描述集 .cache/api.binpb"]
  set --> tool["errcodes"]
  tool -->|"reason 重复 / 格式非法 / 占用保留字"| fail["失败"]
  tool -->|"make proto"| doc["docs/api/error-codes.md"]
  tool -->|"make lint-proto：-check"| cmp{"文档一致？"}
  cmp -->|"否"| fail
```

## 6. 生成代码与使用约定

protoc-gen-go-errors（自研，位于 `tools/cmd/protoc-gen-go-errors`）在 proto 对应的 Go 包中生成 `*_errors.pb.go`，为错误原因枚举添加两个方法，生成代码只依赖标准库：

```go
func (x DeviceErrorReason) Reason() string // "DEVICE_NOT_FOUND"（去掉枚举名前缀）
func (x DeviceErrorReason) Code() int32    // google.rpc.Code 数值（5 = NOT_FOUND）
```

`pkg/errorx` 通过接口 `ReasonCoder`（`Reason() string`、`Code() int32`）接收这些枚举：`errorx.FromReason(r, message)` 创建错误，`errorx.IsReasonOf(err, r)` 判断错误。

由于 biz 不得依赖生成的 proto 代码（AGENTS.md §5），按层分别使用：

| 层 | 定义与返回错误 | 判断错误 |
|---|---|---|
| biz | 在 `internal/biz/errors.go` 中用 errorx 构造函数声明哨兵错误，reason 字符串与 proto 枚举一致 | `errors.Is(err, biz.ErrXxx)`（errorx 按 reason 判等） |
| data、service | 返回 biz 的哨兵错误；需要时也可以用 `errorx.FromReason(devicev1.DeviceErrorReason_…, msg)` | `errors.Is` 或 `errorx.IsReasonOf(err, devicev1.…)` |
| 调用其他服务（data 层的 gRPC 客户端） | — | `errorx.IsReasonOf(err, devicev1.DeviceErrorReason_…)`；grpcx 客户端拦截器已把 status 还原为 errorx |

```go
// services/device/internal/biz/errors.go —— 领域错误（reason 必须与 DeviceErrorReason 一致）
var (
    // ErrDeviceNotFound 表示设备不存在或调用方无权访问。
    ErrDeviceNotFound = errorx.NotFound("DEVICE_NOT_FOUND", "设备不存在")
    // ErrDeviceNameDuplicated 表示同一产品下设备名已存在。
    ErrDeviceNameDuplicated = errorx.AlreadyExists("DEVICE_NAME_DUPLICATED", "设备名已存在")
    // ErrDeviceDisabled 表示设备已禁用。
    ErrDeviceDisabled = errorx.FailedPrecondition("DEVICE_DISABLED", "设备已禁用")
)

// biz：返回领域错误，动态信息放 metadata（返回副本，不修改哨兵）
func (uc *DeviceUsecase) Get(ctx context.Context, tenantID, id uuid.UUID) (*Device, error) {
    d, err := uc.repo.Get(ctx, tenantID, id)
    if err != nil {
        return nil, err // data 层已翻译为 ErrDeviceNotFound 等领域错误
    }
    if d.Disabled() {
        return nil, ErrDeviceDisabled.WithMetadata("device_id", id.String())
    }
    return d, nil
}

// data：把驱动错误翻译成领域错误，并保留原因链
func (r *deviceRepo) Get(ctx context.Context, tenantID, id uuid.UUID) (*biz.Device, error) {
    var row deviceModel
    err := r.db.Conn(ctx).Where("tenant_id = ? AND id = ? AND deleted_at IS NULL", tenantID, id).Take(&row).Error
    if errors.Is(err, gorm.ErrRecordNotFound) {
        return nil, biz.ErrDeviceNotFound.WithMetadata("device_id", id.String())
    }
    if err != nil {
        return nil, fmt.Errorf("查询设备 %s: %w", id, db.MapError(err))
    }
    return toDevice(&row), nil
}
```

哨兵与 proto 的一致性由 service 层的单元测试保证（service 可以引用生成代码）：

```go
// services/device/internal/service/errors_test.go
func TestDomainErrorsMatchProto(t *testing.T) {
    sentinels := map[devicev1.DeviceErrorReason]*errorx.Error{
        devicev1.DeviceErrorReason_DEVICE_ERROR_REASON_DEVICE_NOT_FOUND:       biz.ErrDeviceNotFound,
        devicev1.DeviceErrorReason_DEVICE_ERROR_REASON_DEVICE_NAME_DUPLICATED: biz.ErrDeviceNameDuplicated,
        devicev1.DeviceErrorReason_DEVICE_ERROR_REASON_DEVICE_DISABLED:        biz.ErrDeviceDisabled,
    }
    for v := range devicev1.DeviceErrorReason_name {
        r := devicev1.DeviceErrorReason(v)
        if r == devicev1.DeviceErrorReason_DEVICE_ERROR_REASON_UNSPECIFIED {
            continue
        }
        e, ok := sentinels[r]
        require.True(t, ok, "%s 缺少对应的哨兵错误", r)
        require.Equal(t, r.Reason(), e.Reason())
        require.Equal(t, errorx.Code(r.Code()), e.Code())
    }
}
```

- **ERR-20 必须**：每个领域 reason 先在 proto 枚举中定义，再在 biz 中声明同名哨兵；一致性测试覆盖枚举的全部取值。
- **ERR-21 必须**：service 层直接返回 biz 的错误，由 `pkg/grpcx` 拦截器统一转换；禁止在 handler 中手工拼装 `status.Error`。
- **ERR-22 必须**：判断错误用 `errors.Is` / `errorx.IsReasonOf` / `errorx.IsCode`，禁止比较 message 文本或 `err.Error()`。
- **ERR-23 必须**：未经 errorx 包装的错误到达边界时一律视为 `INTERNAL`；出现这种情况说明有一条错误路径没有归类，应补充 reason。
- **ERR-24 必须**：哨兵错误不可修改；附加信息一律通过 `WithMetadata`、`WithMessage`、`WithCause` 返回副本。

## 7. HTTP 错误体

`pkg/httpx` 的 `ErrorWriter` 统一输出以下 JSON（apigw 经 grpc-gateway 错误处理器调用它）：

| 字段 | 类型 | 说明 |
|---|---|---|
| `code` | number | HTTP 状态码（由错误类别映射，见第 3 节） |
| `reason` | string | 机器可读原因，客户端据此分支；始终存在 |
| `message` | string | 按 `Accept-Language` 本地化的说明，只用于展示 |
| `requestId` | string | 请求 ID，与响应头 `X-Request-Id`、日志字段 `request_id` 相同 |
| `details` | array | 结构化详情：`google.rpc.ErrorInfo`（reason、domain、metadata）；有字段违规时附 `google.rpc.BadRequest` |

```json
{
  "code": 400,
  "reason": "INVALID_ARGUMENT",
  "message": "请求参数校验失败",
  "requestId": "0193f1c2-7b5e-7c3a-9f10-2b6d8e4a1c55",
  "details": [
    {
      "@type": "type.googleapis.com/google.rpc.ErrorInfo",
      "reason": "INVALID_ARGUMENT",
      "domain": "device.iot"
    },
    {
      "@type": "type.googleapis.com/google.rpc.BadRequest",
      "fieldViolations": [
        {"field": "device.display_name", "description": "长度不能超过 64 个字符"}
      ]
    }
  ]
}
```

- **ERR-30 必须**：字段违规以 metadata `field.<字段路径>` = 描述的形式记录（`grpcx.FieldViolationPrefix`），转换时生成 `BadRequest`；字段路径使用 proto 字段名。protovalidate 拦截器已按此方式输出。
- **ERR-31 禁止**：在 `message`、`details` 中暴露内部信息：堆栈、SQL、主机名、内部地址、文件路径、依赖错误原文、密钥。`INTERNAL`、`UNKNOWN`、`DATA_LOSS` 一律只返回通用文案「服务内部错误，请稍后重试」，原因写入边界日志（grpcx 与 httpx 已实现）。
- **ERR-32 推荐**：`RESOURCE_EXHAUSTED`、`UNAVAILABLE` 带上建议的重试等待时间（metadata `retry_after_ms` 或 `retry_after_seconds`），apigw 同时输出 `Retry-After` 头（`pkg/httpx.ErrorWriter` 向上取整到秒；限流超限由 `pkg/ratelimit` 带上 `retry_after_ms`）。

## 8. 国际化

- **ERR-40 必须**：支持 `zh-CN`（默认）与 `en-US`。apigw 根据 `Accept-Language` 协商语言（`errorx.ParseAcceptLanguage`），网关把该头透传为 gRPC metadata `accept-language`；服务间调用原样透传。
- **ERR-41 必须**：错误构造时给出中文默认消息；各语言的消息模板注册到 `errorx.Catalog`（`catalog.Register(lang, map[reason]模板)`），在服务装配时传给 `grpcx.ServerDeps.Catalog` 与 `httpx.ErrorWriter.Catalog`。模板中的 `{key}` 用同名 metadata 的值替换，例如 `"Device {device_id} not found"`。
- **ERR-42 必须**：新增 reason 时同时注册英文模板；没有注册模板的语言回退到中文默认消息。
- **ERR-43 禁止**：在 handler 中根据语言自行拼接面向用户的错误文案。

## 9. 日志与指标

- 边界日志通过 `log.Err(err)` 输出 `error` 与 `error_reason` 字段（详见 [日志规范](logging.md)）：客户端错误类记 INFO，服务端错误类（`INTERNAL`、`UNKNOWN`、`DATA_LOSS`、`UNAVAILABLE`、`DEADLINE_EXCEEDED`）记 ERROR（grpcx 访问日志拦截器已实现）。
- RPC 指标目前按 `grpc_code` 统计（go-grpc-middleware 标准指标）；按 reason 统计的错误计数为规划项。reason 是有限枚举，可以作为指标标签；禁止把 message 或 metadata 的值作为标签（见 [可观测性规范](observability.md)）。

## 10. 设备协议错误码

设备协议（类 Alink）应答中的 `code` 是另一套面向设备的数字码表，定义在 [设备接入协议规范 v1](../protocol/device-protocol-v1.md) 4.4 节，不使用本文的 reason。processor、connector 及应答设备请求的服务需要向设备返回错误时，按该文 4.5 节的映射表把 errorx reason 转换为设备错误码；新增需要设备区分处理的领域 reason 时，同步在映射表中登记。

## 11. 新增 reason 检查清单

- [ ] 在所属领域的 `errors.proto` 中新增枚举值，reason 全局唯一且符合 ERR-01、ERR-02；注释写明场景与 metadata key
- [ ] 执行 `make proto`，生成代码与错误码文档 [`docs/api/error-codes.md`](../api/error-codes.md) 一并提交（`make check-generated` 无差异）
- [ ] 在 biz 中声明同名哨兵错误，一致性测试覆盖新值；注册英文消息模板
- [ ] 业务代码通过哨兵返回错误，单测覆盖该错误路径并按 reason 断言
- [ ] reason 会被其他服务或客户端依赖时，在 proto 注释和设计文档中说明处理方式
