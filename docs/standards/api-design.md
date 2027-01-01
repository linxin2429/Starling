# API 设计规范（Google AIP）

| 项目 | 内容 |
|---|---|
| 适用范围 | `api` 模块中的全部 proto 契约：服务间 gRPC、经 apigw 转码的北向 REST、事件契约中可复用的消息定义 |
| 依据 | AGENTS.md §6；设计文档 §5.10、§7.3；Google AIP（<https://google.aip.dev>）；[ADR-0018 grpc-gateway 与 Google AIP](../adr/0018-grpc-gateway-and-google-aip.md)；改动记录 0003（buf 生成链、公共注解、`pkg/grpcx`、`pkg/httpx`） |
| 门禁 | `make lint-proto`（buf lint + buf format + api-linter）、`make lint-breaking`（buf breaking）、`make check-generated`（生成代码漂移检查）、代码评审 |
| 相关 | [错误码规范](error-codes.md)、[分层规范](layering.md)、[安全规范](security.md)、[消息规范](messaging-nats.md) |

## 1. 总则

- **API-01 必须**：契约先行。proto 是服务间接口与北向 API 的唯一事实来源；先评审 proto，再写实现。
- **API-02 必须**。服务间使用 gRPC。北向 REST 统一由 apigw 通过 grpc-gateway 转码。仅 API-142 登记的 push 实时通道与 P3 托管订阅 WSS 允许 Ingress 直达服务的流式连接入口。
- **API-03 必须**：遵循 Google AIP 的资源化设计。本文对 AIP 的落地取舍见第 1.1 节，取舍之外的 AIP 规则一律遵守。
- **API-04 必须**：proto 通过 buf lint（`STANDARD` + `COMMENTS` 规则集）、buf format、api-linter 和 buf breaking；每个元素（service、rpc、message、field、enum、enum value）都有中文注释（`COMMENTS` 规则集强制）。

### 1.1 AIP 落地取舍

| 主题 | AIP 原文要求 | 本平台做法 | 原因 |
|---|---|---|---|
| Get、Update、自定义方法的返回类型 | 直接返回资源，Delete 返回 `Empty`（AIP-131/134/135） | 遵循 AIP；buf `STANDARD` 中与之冲突的 `RPC_RESPONSE_STANDARD_NAME`、`RPC_REQUEST_RESPONSE_UNIQUE` 两条规则排除（已在 `api/buf.yaml` 中排除，见第 2 节） | 两套规则冲突时以 AIP 为准；不排除则无法同时通过 buf lint 与 api-linter（已实测） |
| 枚举值前缀 | 嵌套枚举不必加前缀（AIP-126） | 遵循 buf `ENUM_VALUE_PREFIX`：嵌套枚举命名为 `State`，取值为 `STATE_ONLINE` | 避免同一包内枚举值冲突，api-linter 不反对 |
| 资源 ID | 推荐客户端指定 ID（AIP-133 的 `{resource}_id`） | ID 一律由服务端生成 UUIDv7，已在 `api/api-linter.yaml` 中禁用 `core::0133::request-id-field` | [ADR-0010](../adr/0010-uuidv7-identifiers.md)：ID 时间有序、不可枚举 |
| 分页 | 只用 `page_token`（AIP-158） | 管理列表额外支持 `skip` 与 `total_size`，供控制台按页码跳转（设计文档 §7.3 的 page 即 `skip / page_size + 1`）；日志与时序只用游标 | 控制台需要页码与总数；`skip`、`total_size` 本身是 AIP-158/132 允许的字段 |
| 长时间运行的操作 | `google.longrunning.Operation`（AIP-151） | 返回领域任务资源（第 9 节）；面向设备群的批量操作返回 command 服务的 Job | Operation 的 `Any` 结果不利于客户端，且需要跨服务统一的 Operations 路由；平台已有 Jobs 引擎 |
| Java 相关文件选项 | 必须设置 `java_package` 等（AIP-191） | 禁用 `core::0191::java-*`（已配置） | 不生成 Java 客户端 |
| 字段名后缀 `_name` | 只有资源名可以叫 `name`（AIP-122） | 禁用 `core::0122::name-suffix`（已配置） | `device_name`、`product_key` 等是设备协议的既定领域术语 |
| 租户 | 资源名可包含父资源 | 资源名不含租户，租户由认证主体确定 | 租户隔离由鉴权与 RLS 保证，避免客户端伪造租户 |

## 2. 目录、包与文件

| 项目 | 约定 | 示例 |
|---|---|---|
| proto 根目录 | `api/proto`（buf module path），目录与包名一致 | `api/proto/iot/device/v1/` |
| 包名 | `iot.<domain>.v1`，domain 与服务名或领域名一致。同一服务的独立部署单元可用 `iot.<domain>.<unit>.v1` | `iot.device.v1`、`iot.common.v1`、`iot.event.v1`、`iot.iam.egress.v1` |
| 服务 | 一个领域可以有多个服务，名称以 `Service` 结尾 | `DeviceService`、`DeviceGroupService` |
| 文件 | lower_snake_case；服务与其请求响应放 `<service>.proto`，跨服务复用的资源可单独成文件，错误原因放 `errors.proto` | `device_service.proto`、`errors.proto` |
| Go 生成代码 | buf managed mode，`go_package` 前缀 `github.com/linxin2429/Starling/api/gen/go`，包名 `<domain>v1`，独立部署单元为 `<unit>v1` | `devicev1`、`egressv1` |
| OpenAPI | `api/gen/openapi` | — |
| 错误 reason 辅助方法 | protoc-gen-go-errors 在同一 Go 包中生成 `*_errors.pb.go`，为 `<Domain>ErrorReason` 枚举生成 `Reason()`、`Code()`（只依赖标准库） | `devicev1.DeviceErrorReason` |
| 事件契约 | `api/proto/iot/event/v1` | 见 [消息规范](messaging-nats.md) |
| 公共定义 | `api/proto/iot/common/v1`：`annotations.proto`（方法注解 `auth`、错误码注解、`PrincipalType`）、`errors.proto`（`CommonErrorReason`）、`types.proto`（通用类型） | — |
| 生成配置 | `api/buf.yaml`、`api/buf.gen.yaml`、`api/api-linter.yaml`；插件为 `.cache/tools/bin` 中的本地二进制；`make proto` 生成 | — |

`api/buf.yaml` 当前内容：

```yaml
# buf 模块配置：proto 源位于 proto/，生成代码见 buf.gen.yaml
version: v2
modules:
  - path: proto
deps:
  - buf.build/googleapis/googleapis
  - buf.build/bufbuild/protovalidate
  - buf.build/grpc-ecosystem/grpc-gateway
lint:
  use:
    - STANDARD
    - COMMENTS
  except:
    # 与 Google AIP 冲突：Get / Update / Create 直接返回资源（AIP-131/133/134），见 docs/standards/api-design.md
    - RPC_REQUEST_RESPONSE_UNIQUE
    - RPC_RESPONSE_STANDARD_NAME
  rpc_allow_google_protobuf_empty_requests: false
  # AIP-135：Delete 返回 google.protobuf.Empty
  rpc_allow_google_protobuf_empty_responses: true
breaking:
  use:
    - FILE
```

`api/api-linter.yaml` 当前内容：

```yaml
# api-linter 配置（Google AIP 检查）。关闭的规则必须写明原因，并与 docs/standards/api-design.md 保持一致。
- included_paths:
    - "**/*.proto"
  disabled_rules:
    # 仅生成 Go 代码，不需要 Java 选项
    - "core::0191::java-package"
    - "core::0191::java-outer-classname"
    - "core::0191::java-multiple-files"
    # device_name / product_key 等为设备协议的既定领域术语
    - "core::0122::name-suffix"
    # 资源 ID 一律由服务端生成 UUIDv7（ADR-0010），不支持客户端指定 {resource}_id
    - "core::0133::request-id-field"
- included_paths:
    - "iot/testing/**/*.proto"
  disabled_rules:
    # 框架测试专用的 proto，不对外暴露
    - "all"
```

豁免规则的方式：

- 只影响个别字段或消息时，用行内注释就近豁免并写明理由，例如 `DomainEvent.payload` 上的 `(-- api-linter: core::0146::any=disabled aip.dev/not-precedent: 领域事件载荷天然多态 --)`；
- 需要全局关闭的规则写入 `api/api-linter.yaml` 并在注释中写明理由，同时更新本节与第 1.1 节，在改动记录中说明。

## 3. 资源与命名

- **API-10 必须**：API 围绕资源建模。资源名（AIP-122）格式为 `{集合}/{id}`，嵌套资源为 `{父集合}/{父 id}/{集合}/{id}`；资源消息的 `name` 字段保存资源名，标注 `IDENTIFIER`。
- **API-11 必须**：REST 路径由资源名映射而来：`/api/v1/{name=devices/*}` 对外就是 `/api/v1/devices/{id}`，与设计文档 §7.3 的 `/api/v1/{复数}/{id}` 一致。
- **API-12 必须**：集合 ID 为 lowerCamelCase 复数：`devices`、`deviceGroups`、`thingModels`、`otaPackages`。
- **API-13 必须**：`{id}` 为服务端生成的 UUIDv7 字符串；`productKey`、`deviceName` 这类业务键是资源的普通字段，不作为资源名。例外：data 的 `dlqMessages/{sequence}` 使用 DLQ 流序号，死信不落库，流序号是它唯一稳定的标识；DLQ 流重建后序号失效，死信也随之消失。
- **API-14 必须**：资源类型（AIP-123）写成 `<domain>.iot/<Type>`，如 `device.iot/Device`、`product.iot/Product`；`<domain>.iot` 与该服务错误的 `ErrorInfo.domain`（`<服务名>.iot`）使用同一命名。
- **API-15 必须**：引用其他资源的字段保存对方的资源名，并标注 `google.api.resource_reference`（如 `string product`，值为 `products/{id}`）；内部实现中由 service 层解析为 UUID。
- **API-16 必须**：资源名中不包含租户；租户一律取自认证主体，禁止客户端通过请求字段传入 `tenant_id` 改变访问范围。`X-Tenant-Id` 头只供被授权代管多个租户的主体（平台管理员 `padm`）使用：apigw 校验后把内部主体的租户改写为目标租户（`htid` 记录本人租户），不再转发该头；其他主体携带即返回 `TENANT_MISMATCH`。服务端只从主体取租户，不读取 `x-tenant-id`（apigw 设计第 5.4 节）。
- **API-17 必须**：字段名为 lower_snake_case（JSON 中自动转为 lowerCamelCase）；布尔字段不加 `is_` 前缀（AIP-140）；时间字段以 `_time` 结尾并使用 `google.protobuf.Timestamp`（AIP-142）；时长用 `google.protobuf.Duration`；带单位的数值在名字中写单位（`size_bytes`，AIP-141）。
- **API-18 推荐**：资源使用 AIP-148 标准字段：`name`、`display_name`、`create_time`、`update_time`、`delete_time`（软删除）、`etag`、`state`。

## 4. 方法

### 4.1 标准方法

| 方法 | HTTP | 请求 | 响应 | 幂等 | 说明 |
|---|---|---|---|---|---|
| Get | `GET /api/v1/{name=devices/*}` | `GetDeviceRequest{name}` | `Device` | 是 | 不存在或无权访问统一返回 `NOT_FOUND` |
| List | `GET /api/v1/devices` | `page_size`、`page_token`、`skip`、`filter`、`order_by` | `ListDevicesResponse{devices, next_page_token, total_size}` | 是 | 见第 7、8 节 |
| Create | `POST /api/v1/devices`，`body: "device"` | `CreateDeviceRequest{device, request_id}` | `Device` | 带 `request_id` 时幂等 | ID 由服务端生成 |
| Update | `PATCH /api/v1/{device.name=devices/*}`，`body: "device"` | `UpdateDeviceRequest{device, update_mask}` | `Device` | 是 | 见第 5、6 节 |
| Delete | `DELETE /api/v1/{name=devices/*}` | `DeleteDeviceRequest{name, etag}` | `google.protobuf.Empty` | 是 | 软删除资源返回资源本身（AIP-164） |

### 4.2 自定义方法与批量方法

- **API-20 必须**：无法用标准方法表达的操作使用自定义方法（AIP-136）：动词为 lowerCamelCase，跟在冒号后，`POST` + `body: "*"`；只读的自定义方法可以用 `GET`。
  - 资源级：`POST /api/v1/devices/{id}:disable`、`:enable`、`:resetSecret`
  - 集合级：`POST /api/v1/devices:import`、`GET /api/v1/devices:search`
- **API-21 必须**：批量操作使用 `:batchGet`（GET）、`:batchCreate`、`:batchUpdate`、`:batchDelete`（POST）（AIP-231/233/234/235）；单次最多 500 项；默认原子语义，需要部分成功时在响应中返回逐项结果，并在方法注释中写明。
- **API-22 必须**：方法名为「动词 + 名词」：`GetDevice`、`ListDevices`、`DisableDevice`、`BatchCreateDevices`。

### 4.3 完整示例

以下示例基于仓库中实际的 `annotations.proto`，已按第 2 节的 `api/buf.yaml` 与 `api/api-linter.yaml` 通过 buf lint、buf format 与 api-linter 校验，可作为新服务的起点：

```proto
syntax = "proto3";

package iot.device.v1;

import "buf/validate/validate.proto";
import "google/api/annotations.proto";
import "google/api/client.proto";
import "google/api/field_behavior.proto";
import "google/api/field_info.proto";
import "google/api/resource.proto";
import "google/protobuf/empty.proto";
import "google/protobuf/field_mask.proto";
import "google/protobuf/timestamp.proto";
import "iot/common/v1/annotations.proto";

// 为使示例自洽而在此声明 Product 资源；实际由 iot/product/v1 定义，本文件 import 即可。
option (google.api.resource_definition) = {
  type: "product.iot/Product"
  pattern: "products/{product}"
};

// DeviceService 管理设备的注册信息与生命周期。
service DeviceService {
  // GetDevice 获取单个设备。
  rpc GetDevice(GetDeviceRequest) returns (Device) {
    option (google.api.http) = {get: "/api/v1/{name=devices/*}"};
    option (google.api.method_signature) = "name";
    option (iot.common.v1.auth) = {permission: "device:device:read"};
  }

  // ListDevices 分页列出设备。
  rpc ListDevices(ListDevicesRequest) returns (ListDevicesResponse) {
    option (google.api.http) = {get: "/api/v1/devices"};
    option (iot.common.v1.auth) = {permission: "device:device:read"};
  }

  // CreateDevice 创建设备。
  rpc CreateDevice(CreateDeviceRequest) returns (Device) {
    option (google.api.http) = {
      post: "/api/v1/devices"
      body: "device"
    };
    option (google.api.method_signature) = "device";
    option (iot.common.v1.auth) = {
      permission: "device:device:create"
      audit: true
    };
  }

  // UpdateDevice 按 update_mask 更新设备。
  rpc UpdateDevice(UpdateDeviceRequest) returns (Device) {
    option (google.api.http) = {
      patch: "/api/v1/{device.name=devices/*}"
      body: "device"
    };
    option (google.api.method_signature) = "device,update_mask";
    option (iot.common.v1.auth) = {
      permission: "device:device:update"
      audit: true
    };
  }

  // DeleteDevice 删除设备；关联数据由删除 saga 异步清理。
  rpc DeleteDevice(DeleteDeviceRequest) returns (google.protobuf.Empty) {
    option (google.api.http) = {delete: "/api/v1/{name=devices/*}"};
    option (google.api.method_signature) = "name";
    option (iot.common.v1.auth) = {
      permission: "device:device:delete"
      audit: true
    };
  }

  // DisableDevice 禁用设备：立即踢线并拒绝后续认证。
  rpc DisableDevice(DisableDeviceRequest) returns (Device) {
    option (google.api.http) = {
      post: "/api/v1/{name=devices/*}:disable"
      body: "*"
    };
    option (google.api.method_signature) = "name";
    option (iot.common.v1.auth) = {
      permission: "device:device:disable"
      audit: true
    };
  }
}

// Device 设备。
message Device {
  option (google.api.resource) = {
    type: "device.iot/Device"
    pattern: "devices/{device}"
    singular: "device"
    plural: "devices"
  };

  // State 设备状态（只读的合成值：由启用标志、激活时间与连接状态合成，docs/design/device.md §5.3）。
  enum State {
    // 未指定。
    STATE_UNSPECIFIED = 0;
    // 未激活。
    STATE_INACTIVE = 1;
    // 在线。
    STATE_ONLINE = 2;
    // 离线。
    STATE_OFFLINE = 3;
    // 休眠（LwM2M 队列模式、NB 设备）。
    STATE_SLEEPING = 4;
    // 已禁用。
    STATE_DISABLED = 5;
  }

  // 资源名，格式 devices/{device}，{device} 为 UUIDv7。
  string name = 1 [(google.api.field_behavior) = IDENTIFIER];
  // 所属产品的资源名，创建时必填（由 biz 校验，见 API-113），创建后不可修改。
  string product = 2 [
    (google.api.field_behavior) = REQUIRED,
    (google.api.field_behavior) = IMMUTABLE,
    (google.api.resource_reference).type = "product.iot/Product",
    (buf.validate.field).string.pattern = "^products/[0-9a-f-]{36}$",
    (buf.validate.field).ignore = IGNORE_IF_ZERO_VALUE
  ];
  // 设备名（设备协议 §2.1），产品内唯一，不含点号；创建时必填（由 biz 校验，见 API-113），创建后不可修改。
  string device_name = 3 [
    (google.api.field_behavior) = REQUIRED,
    (google.api.field_behavior) = IMMUTABLE,
    (buf.validate.field).string.pattern = "^[A-Za-z0-9_@:-]{4,64}$",
    (buf.validate.field).ignore = IGNORE_IF_ZERO_VALUE
  ];
  // 显示名。
  string display_name = 4 [
    (google.api.field_behavior) = OPTIONAL,
    (buf.validate.field).string.max_len = 64
  ];
  // 生命周期状态。
  State state = 5 [(google.api.field_behavior) = OUTPUT_ONLY];
  // 创建时间。
  google.protobuf.Timestamp create_time = 6 [(google.api.field_behavior) = OUTPUT_ONLY];
  // 最后更新时间。
  google.protobuf.Timestamp update_time = 7 [(google.api.field_behavior) = OUTPUT_ONLY];
  // 乐观锁标记（AIP-154），由服务端根据 revision 生成，客户端原样回传。
  string etag = 8 [(google.api.field_behavior) = OPTIONAL];
}

// GetDeviceRequest 获取设备的请求。
message GetDeviceRequest {
  // 设备资源名。
  string name = 1 [
    (google.api.field_behavior) = REQUIRED,
    (google.api.resource_reference).type = "device.iot/Device",
    (buf.validate.field).string.pattern = "^devices/[0-9a-f-]{36}$"
  ];
}

// ListDevicesRequest 列出设备的请求。
message ListDevicesRequest {
  // 每页条数，默认 20；超过 500 时按 500 处理（AIP-158），负数报错。
  int32 page_size = 1 [
    (google.api.field_behavior) = OPTIONAL,
    (buf.validate.field).int32.gte = 0
  ];
  // 上一页响应中的 next_page_token。
  string page_token = 2 [(google.api.field_behavior) = OPTIONAL];
  // 跳过的条数，用于控制台按页码跳转。
  int32 skip = 3 [
    (google.api.field_behavior) = OPTIONAL,
    (buf.validate.field).int32 = {
      gte: 0
      lte: 10000
    }
  ];
  // 过滤条件（AIP-160）。
  string filter = 4 [
    (google.api.field_behavior) = OPTIONAL,
    (buf.validate.field).string.max_len = 1024
  ];
  // 排序（AIP-132），如 "create_time desc"。
  string order_by = 5 [(google.api.field_behavior) = OPTIONAL];
}

// ListDevicesResponse 列出设备的响应。
message ListDevicesResponse {
  // 当前页的设备。
  repeated Device devices = 1;
  // 下一页令牌，为空表示没有更多数据。
  string next_page_token = 2;
  // 满足过滤条件的总数。
  int32 total_size = 3;
}

// CreateDeviceRequest 创建设备的请求。
message CreateDeviceRequest {
  // 要创建的设备。
  Device device = 1 [
    (google.api.field_behavior) = REQUIRED,
    (buf.validate.field).required = true
  ];
  // 幂等请求 ID（AIP-155），客户端生成的 UUIDv4。
  string request_id = 2 [
    (google.api.field_behavior) = OPTIONAL,
    (google.api.field_info).format = UUID4,
    (buf.validate.field).string.uuid = true,
    (buf.validate.field).ignore = IGNORE_IF_ZERO_VALUE
  ];
}

// UpdateDeviceRequest 更新设备的请求。
message UpdateDeviceRequest {
  // 要更新的设备，name 标识目标资源，etag 用于乐观锁。
  Device device = 1 [
    (google.api.field_behavior) = REQUIRED,
    (buf.validate.field).required = true
  ];
  // 要更新的字段；"*" 表示全量替换（AIP-134）。
  google.protobuf.FieldMask update_mask = 2 [(google.api.field_behavior) = OPTIONAL];
}

// DeleteDeviceRequest 删除设备的请求。
message DeleteDeviceRequest {
  // 设备资源名。
  string name = 1 [
    (google.api.field_behavior) = REQUIRED,
    (google.api.resource_reference).type = "device.iot/Device",
    (buf.validate.field).string.pattern = "^devices/[0-9a-f-]{36}$"
  ];
  // 期望的 etag，不匹配时返回 ABORTED（AIP-154）。
  string etag = 2 [(google.api.field_behavior) = OPTIONAL];
}

// DisableDeviceRequest 禁用设备的请求。
message DisableDeviceRequest {
  // 设备资源名。
  string name = 1 [
    (google.api.field_behavior) = REQUIRED,
    (google.api.resource_reference).type = "device.iot/Device",
    (buf.validate.field).string.pattern = "^devices/[0-9a-f-]{36}$"
  ];
  // 幂等请求 ID（AIP-155），客户端生成的 UUIDv4。
  string request_id = 2 [
    (google.api.field_behavior) = OPTIONAL,
    (google.api.field_info).format = UUID4,
    (buf.validate.field).string.uuid = true,
    (buf.validate.field).ignore = IGNORE_IF_ZERO_VALUE
  ];
}
```

## 5. 更新：PATCH 与 field_mask

- **API-30 必须**：更新使用 `PATCH` + `google.protobuf.FieldMask update_mask`（AIP-134），`update_mask` 标注 `OPTIONAL`。
- **API-31 必须**：语义如下：
  - 省略 `update_mask`：只更新请求中有值的字段。REST 的掩码只取自查询参数 `updateMask`，路径可写 lowerCamelCase 或 snake_case，网关不从请求体推断；
  - `update_mask` 为 `*`：全量替换（未提供的可变字段被清空）；
  - mask 中出现未知或不可更新的字段：`INVALID_ARGUMENT`（metadata `field.update_mask` 说明原因）；
  - 修改 `IMMUTABLE` 字段：`INVALID_ARGUMENT`；
  - `OUTPUT_ONLY` 字段出现在请求中：忽略（AIP-203）。
- **API-32 必须**：service 层按「可更新字段白名单」把 mask 映射到领域对象，禁止把请求对象直接合并进数据库记录（防止批量赋值漏洞）。
- **API-33 禁止**：用 `PUT` 做部分更新，或者为每个字段单独开一个 `SetXxx` 方法。

## 6. etag 与并发控制

- **API-40 必须**：会被并发修改的资源带 `etag` 字段（AIP-154）。etag 由数据库的 `revision` 列生成，对客户端是不透明字符串，客户端不得解析。
- **API-41 必须**：Update 读取 `device.etag`，Delete 和有状态变化的自定义方法读取请求中的 `etag`；REST 客户端也可以用 `If-Match` 头传递（网关透传为 metadata `if-match`）。不匹配时返回 `ABORTED` / `CONFLICT`（HTTP 409）。
- **API-42 推荐**：控制台的编辑类操作总是回传 etag；未携带 etag 时按最后写入为准。

## 7. 分页

| 场景 | 请求 | 响应 | 约束 |
|---|---|---|---|
| 管理列表（设备、产品、用户等） | `page_size`、`page_token`、`skip` | `next_page_token`、`total_size` | `page_size` 默认 20，超过 500 按 500 处理，负数报错；`skip` ≤ 10000 |
| 日志与时序数据 | `page_size`、`page_token` | `next_page_token` | 只用游标（按 ts）；不返回总数；单页点数受租户查询上限约束 |

- **API-50 必须**：`page_token` 是不透明字符串（编码游标与查询条件摘要）；条件变化或令牌无效时返回 `INVALID_ARGUMENT`（metadata `field.page_token`）。
- **API-51 必须**：响应中 `next_page_token` 为空表示没有更多数据；客户端不得根据返回条数判断是否结束。
- **API-52 必须**：控制台按页码跳转时使用 `skip = (页码 - 1) × page_size`；超过 10000 时改用过滤条件缩小范围。
- **API-53 禁止**：不分页的 List 方法（数据量确定且很小的字典类除外，需在注释中说明上限）。

## 8. 过滤与排序

- **API-60 必须**：过滤使用 AIP-160 风格的 `filter` 字符串，支持 `=`、`!=`、`<`、`<=`、`>`、`>=`、`:`（包含）、`AND`、`OR`、`NOT` 与括号；每个方法在注释中列出可过滤字段（白名单）。
- **API-61 必须**：设备检索 DSL（如 `product_key="x" AND tags.region="sh" AND state=STATE_ONLINE AND firmware_version<"1.2"`，字段名与取值跟资源字段一致）是该语法的子集，由 `protocol/dsl` 统一解析，同时用于动态分组和 Job 目标。
- **API-62 必须**：排序使用 `order_by`（AIP-132），格式 `"create_time desc, display_name"`；只允许有索引支撑的字段。
- **API-63 必须**：`filter` 长度不超过 1024；解析失败或引用非白名单字段返回 `INVALID_ARGUMENT`（metadata `field.filter` 说明位置与原因）。

## 9. 长任务

- **API-70 必须**：执行时间可能超过 30 秒、或涉及大量设备与数据的操作（导入、导出、重放、批量下发）不得同步执行，立即返回一个可查询的任务资源。command 的同步服务调用与属性获取按此上限设计：等待设备应答最长 30 秒，apigw 对该后端的截止时间为 33 秒，多出的 3 秒只用于授权、落库与返回结果。
- **API-71 必须**：面向设备群的属性设置、服务调用、作业通知、配置推送、影子写入和 OTA 共用 [JobService.CreateJob](../../api/proto/iot/command/v1/job_service.proto)，立即返回可查询的 [Job](../../api/proto/iot/command/v1/job.proto) 资源。批量任务可暂停、恢复和取消，状态映射见 [Jobs 第 8.1 节](../design/p4-jobs.md#81-生产)。
- **API-72 必须**：其他长任务返回所属服务的任务资源，命名 `<动作>Tasks`（如 `deviceImportTasks/{id}`、`exportTasks/{id}`），字段统一为：

  | 字段 | 说明 |
  |---|---|
  | `name` | 资源名 |
  | `state` | `STATE_QUEUED` / `STATE_RUNNING` / `STATE_SUCCEEDED` / `STATE_FAILED` / `STATE_CANCELED` |
  | `progress_percent` | 0～100 |
  | `create_time`、`start_time`、`end_time` | 时间 |
  | `result` | 累计结果：计数与结果文件的元数据（大小、过期时间、是否过期），失败或取消时也可以有部分结果；不含下载地址，下载地址由服务的专用方法（如 `Generate*TaskDownloadUrl`）签发短期预签名 URL 并写审计（ADR-0036 约定 7） |
  | `error` | `google.rpc.Status`，失败时填写 |

- **API-73 必须**：任务资源支持 Get、List；可取消的任务提供 `:cancel`；状态变化同时推送到 push 服务，客户端不必高频轮询。
  - [ADR-0052](../adr/0052-p3-access-and-isolation.md) 的 P3 增量只对 `rulePublishTasks`、`ruleRecomputeTasks` 收紧 ADR-0036 约定 8、10。Get、List、取消、差异查询及任务提示均只面向直接发起的 USER 本人并校验相应权限，其他主体包括 ALL 不可借范围访问。内部托管发布无北向任务。其他任务沿用原可见性，导出文件签发另验权。

```mermaid
stateDiagram-v2
  [*] --> STATE_QUEUED: 提交
  STATE_QUEUED --> STATE_RUNNING: 开始执行
  STATE_RUNNING --> STATE_SUCCEEDED: 完成
  STATE_RUNNING --> STATE_FAILED: 出错
  STATE_QUEUED --> STATE_CANCELED: cancel
  STATE_RUNNING --> STATE_CANCELED: cancel
  STATE_SUCCEEDED --> [*]
  STATE_FAILED --> [*]
  STATE_CANCELED --> [*]
```

## 10. 幂等

- **API-80 必须**：Create、有副作用的自定义方法、批量方法都带 `string request_id`（AIP-155），标注 `OPTIONAL` 与 `field_info.format = UUID4`，由客户端生成 UUIDv4。
  - 受控例外：内部天然幂等的批量方法可以不带 `request_id`，须同时满足：① 方法设置 `internal: true`，只接受 `PRINCIPAL_TYPE_SERVICE` 主体，调用方白名单由配置强制校验；② 每一条都按调用方身份加业务键加版本做条件 upsert 或条件取消，重复请求的结果确定（例如返回同一 ID 的 `UNCHANGED`）；③ 在 PG 事务内执行：单租户的批在一个事务内执行，返回 `UNAVAILABLE` 时已回滚；可以跨租户的批按租户分组，每个租户组在一个 PG 事务内执行，整批失败时可能部分租户组已提交，重试结果由版本条件保证确定；④ proto 注释写明属于本例外及幂等依据。新增例外必须写 ADR 并登记到本条。
  - scheduler 的 `ScheduleTimers` / `CancelTimers` 沿用 [ADR-0040](../adr/0040-scheduler-timers-grpc-and-timers-stream.md) 的例外。跨租户按组提交，整批 `UNAVAILABLE` 时部分组可能已提交。登记在版本水位保留期内可以任意重试，同一版本只有首次登记生效，重试得到原 ID 的 `UNCHANGED` 或 `SUPERSEDED`（[ADR-0083](../adr/0083-timer-first-content.md)）。无条件取消重试可能取消后继，调用方应固定版本上限。
  - scheduler 的 `ScheduleTimerIntents` 不属于已批准的例外（[ADR-0076](../adr/0076-timer-intent-receipts.md) 已否决），不向任何调用方授权，等待删除。该内部方法只接受显式授予 `scheduler:timer:scheduleIntents` 的服务主体，默认均不授权。跨租户批次可重组，各租户事务按调用方和逐条 `intent_id` 核对内容、版本和回执。受理窗口内重试已提交条目不再校验到期上限，按当前状态返回原 ID 的 `UNCHANGED` 或 `SUPERSEDED`。意图超窗、同标识改内容或新意图超过锁内主库判定的到期上限返回 `INVALID_ARGUMENT`，已提交的其他租户组仍然有效。没有取得回执的配额拒绝可重试。
  - [ADR-0062](../adr/0062-ota-ownership-and-signing.md) 登记的例外为 ota 的 `PrepareUpgrades` 与 command 的 `ReportJobExecutions`。两者只接受对方的服务主体，在单租户事务内核对任务归属，按 `(execution_id, attempt)` 条件更新。重试使用原执行 ID 和尝试次数，同一次尝试不会重复占用、计数或归档。整批返回 `UNAVAILABLE` 时事务已回滚。
- **API-81 必须**：服务端以「租户 + 方法 + request_id」为键记录处理结果 24 小时：
  - 首次请求：正常处理并记录结果；
  - 重复请求且请求内容一致：直接返回首次结果；
  - 重复请求但内容不同：`INVALID_ARGUMENT`（metadata `field.request_id`）；
  - 首次请求仍在处理：`ABORTED` / `CONFLICT`。
  - P3 对可以输出 `SENSITIVITY_SECRET` 的方法（不计 `INPUT_ONLY`）先验当前权限，只记录主体、不可逆请求摘要、完成标志与必要的审计引用，禁止为幂等回放保存票据、正文、下载签名或派发密钥。确定成功后同键重试返回 `CONFLICT`，携带 `idempotency_state=completed_not_replayable`。与 API-82 一致。业务实体与必要的受保护交付事实仍按各自的保留策略管理。
- **API-82 必须**：REST 客户端使用 `Idempotency-Key` 请求头表达幂等，语义同 API-81，由 **apigw 统一处理**（apigw 设计第 5.5、8.6 节），不转发给后端：
  - 只对已认证的非 GET 请求生效（匿名路由与 GET 忽略该头）；键为「租户 + 调用主体 + HTTP 方法与路由模板 + `Idempotency-Key`」，记录请求摘要与响应 24 小时；
  - 内容不同返回 `IDEMPOTENCY_KEY_REUSED`（400）；仍在处理返回 `CONFLICT`（409，metadata `idempotency_state = in_progress`）；回放带响应头 `Idempotent-Replayed: true`；
  - 结果分三类：确定结果（2xx 与确定性 4xx）记录 24 小时并回放；确定未执行（请求未发到后端，或后端明确返回 `UNAVAILABLE`、`RESOURCE_EXHAUSTED`、`ABORTED`、`UNIMPLEMENTED`，以及 401、408、429）不记录，可用同一键重试；请求已发到后端后超时、传输中途中断或后端返回 `INTERNAL` 类错误时记为结果未知，重复请求返回 `CONFLICT`（`idempotency_state = outcome_unknown`），客户端先查询资源再换新键。后端返回 `UNAVAILABLE`、`RESOURCE_EXHAUSTED`、`ABORTED` 时事务必须已回滚，不得留下部分提交的副作用。command 在指令创建之后、确定没有写到设备时返回这类错误，保留一条 FAILED 记录供排查：没有任何下行，也不会再产生下行，不属于部分提交的副作用（[command 设计](../design/command.md) 第 5.5、9.5 节）；
  - 客户端断开不取消已占位的请求，重试时直接回放；
  - 响应中可能输出 `SENSITIVITY_SECRET` 字段（不计 `INPUT_ONLY` 字段）的方法（如签发访问密钥）不保存响应体，重复请求返回 `CONFLICT`（`idempotency_state = completed_not_replayable`）；记录受租户与全局预算约束，预算耗尽时返回 `RATE_LIMITED`（`idempotency_state = quota_exhausted`）且不转发；
  - apigw 不解析业务请求体：请求体中的 `request_id` 字段仍按 API-81 由服务处理，服务间调用（API-83）只能依赖它；北向 REST 客户端应使用 `Idempotency-Key`。
- **API-83 必须**：服务间调用（Jobs、规则动作、saga）重试有副作用的方法时必须带 `request_id`；API-80 受控例外清单中的方法除外，按其登记的幂等依据重试。

```mermaid
sequenceDiagram
  participant C as 客户端
  participant G as apigw
  participant S as device
  C->>G: POST /api/v1/devices（Idempotency-Key K）
  G->>G: 查询 K 的处理记录（键含租户与调用主体）
  alt 首次请求
    G->>G: 占位（处理中）
    G->>S: CreateDevice
    S-->>G: Device
    G->>G: 保存 K 对应的响应与请求摘要（24h）
    G-->>C: 200 Device
  else 重复且内容一致
    G-->>C: 200 回放首次响应（Idempotent-Replayed: true）
  else 重复但内容不同
    G-->>C: 400 IDEMPOTENCY_KEY_REUSED
  else 首次请求仍在处理
    G-->>C: 409 CONFLICT（in_progress）
  else 首次请求结果未知（超时或中途断连）
    G-->>C: 409 CONFLICT（outcome_unknown）
  end
```

## 11. JSON 约定

网关使用 protojson（`pkg/httpx.GatewayOptions`），选项为：字段名 lowerCamelCase、枚举输出名称、`EmitUnpopulated: true`（输出零值，响应结构稳定）、`DiscardUnknown: true`（忽略未知字段，保证滚动升级期间新旧版本互通）。

| 类型 | JSON 表示 | 示例 |
|---|---|---|
| 字段名 | lowerCamelCase | `displayName`、`createTime` |
| `int64` / `uint64` / `fixed64` | **字符串** | `"totalBytes": "1073741824"` |
| 枚举 | 字符串（完整枚举值名），零值为 `*_UNSPECIFIED` | `"state": "STATE_ONLINE"` |
| `google.protobuf.Timestamp` | RFC 3339，UTC，`Z` 结尾 | `"createTime": "2026-11-07T08:30:00Z"` |
| 时序数据点时间 | 毫秒时间戳（`int64`，因此是字符串） | `"ts": "1794040200000"` |
| `google.protobuf.Duration` | 秒数字符串 | `"timeout": "1.500s"` |
| `google.protobuf.FieldMask` | 逗号分隔的 lowerCamelCase 路径 | `"updateMask": "displayName,labels"` |
| `bytes` | Base64 | — |
| 未知字段 | 忽略；JSON 无法解析，或正文之后还有多余内容时，返回 400 `INVALID_ARGUMENT` | — |

- **API-90 必须**：客户端必须容忍响应中出现新增字段和新增枚举值（向后兼容的前提）。
- **API-91 禁止**：在 JSON 中用数字表示枚举、用浮点数表示 int64、用本地时区表示时间。

```json
{
  "name": "devices/0193f1c2-7b5e-7c3a-9f10-2b6d8e4a1c55",
  "product": "products/0193f1b0-11aa-7d42-8c3e-5f6a7b8c9d0e",
  "deviceName": "meter-0001",
  "displayName": "1 号楼电表",
  "state": "STATE_ONLINE",
  "createTime": "2026-11-07T08:30:00Z",
  "updateTime": "2026-11-07T09:00:12.345Z",
  "etag": "Wzc0XQ"
}
```

## 12. 字段与类型约定

- **API-100 必须**：枚举嵌套在使用它的消息中（单处使用时），零值为 `<ENUM>_UNSPECIFIED` 且不作为有效输入（protovalidate `enum.defined_only` + `not_in: [0]`）。
- **API-101 必须**：金额使用 `google.type.Money` 或十进制字符串（`google.type.Decimal`），禁止 `float`/`double`。
- **API-102 必须**：`repeated` 与 `map` 字段设置数量上限（protovalidate `max_items` / `max_pairs`）。
- **API-103 推荐**：标量字段需要区分「未设置」与「零值」且不在 field_mask 语义内时，使用 `optional`。
- **API-104 推荐**：物模型属性值等真正动态的数据使用 `google.protobuf.Value` / `Struct`，并在注释中说明 schema 来源；其他情况禁止用 `Any`、`Struct` 逃避建模。

## 13. 参数校验（protovalidate）

- **API-110 必须**：请求字段的格式约束用 protovalidate（`buf.validate`）声明，`pkg/grpcx` 的服务端拦截器在调用 handler 之前统一校验；失败返回 `INVALID_ARGUMENT` / `INVALID_ARGUMENT`，每个违规字段记为 metadata `field.<字段路径>`，转换为 `google.rpc.BadRequest`（见 [错误码规范](error-codes.md)）。
- **API-111 必须**：`field_behavior = REQUIRED` 只是文档与 linter 语义，必须同时用 protovalidate 表达运行时约束（`required`、`min_len`、`pattern` 等）。
- **API-112 必须**：资源存在性、状态、唯一性等需要查库的校验放在 biz，不写进 protovalidate。
- **API-113 必须**：资源消息同时用于 Create 与 Update（PATCH）。protovalidate 对 proto3 隐式字段的零值同样执行规则，而拦截器校验整个请求、不看 `update_mask`，所以「Create 必填、Update 可选」的字段必须加 `(buf.validate.field).ignore = IGNORE_IF_ZERO_VALUE`，或者不使用零值必然违规的规则（`min_len: 1`、`min_items: 1`、`not_in: [0]` 等）；Create 的必填语义由 biz 的创建校验判定，`update_mask` 显式包含而值为零的必填字段也由 biz 拒绝，均返回 `INVALID_ARGUMENT` 并带 `field.<字段路径>` 元数据。service 单测覆盖「只带单个字段的 PATCH 通过校验」。

常用规则：

| 场景 | 规则 |
|---|---|
| 资源名 | `(buf.validate.field).string.pattern = "^devices/[0-9a-f-]{36}$"` |
| 可选的 UUID | `string.uuid = true` + `ignore = IGNORE_IF_ZERO_VALUE` |
| 资源消息中 Create 必填的字段 | 格式规则 + `ignore = IGNORE_IF_ZERO_VALUE`，必填由 biz 判定（API-113） |
| 文本长度 | `string.max_len = 64`（按字符计） |
| 分页 | `int32.gte = 0` |
| 数组数量 | `repeated.max_items = 500` |
| 跨字段约束 | 消息级 CEL：`option (buf.validate.message).cel = {id: "...", message: "...", expression: "..."}` |

## 14. 权限码与审计注解

每个 RPC 都必须通过方法选项 `(iot.common.v1.auth)` 声明认证、鉴权与审计要求，`pkg/grpcx` 的拦截器在运行时读取并执行。注解定义见 `api/proto/iot/common/v1/annotations.proto`（同一文件还定义了错误码注解、字段敏感级别注解 `sensitivity` 与 `PrincipalType`）：

```proto
syntax = "proto3";

package iot.common.v1;

import "google/protobuf/descriptor.proto";
import "google/rpc/code.proto";

// AuthRule 声明 RPC 方法的认证、鉴权与审计要求，由各服务的 gRPC 拦截器统一执行。
// 未声明 AuthRule 的方法默认拒绝访问（安全默认）。
message AuthRule {
  // 权限码，格式为 {模块}:{资源}:{动作}，例如 device:device:read；allow_anonymous 为 true 时可为空。
  string permission = 1;
  // 为 true 时允许匿名访问，无需认证（例如登录、获取 JWKS）。
  bool allow_anonymous = 2;
  // 为 true 时记录业务审计日志（变更类操作应开启）。
  bool audit = 3;
  // 允许的调用主体类型。为空时按 API-121 取默认值：internal 方法只允许 SERVICE，其他方法只允许 USER 与 APP。
  repeated PrincipalType principal_types = 4;
  // 为 true 表示仅供平台内部服务调用，apigw 不得对外暴露。
  bool internal = 5;
}

// 方法级扩展：认证、鉴权与审计规则。
extend google.protobuf.MethodOptions {
  // 方法级认证与鉴权规则。
  AuthRule auth = 51000;
}

// 枚举级扩展：错误原因枚举。
extend google.protobuf.EnumOptions {
  // 标记该枚举为错误原因枚举，并指定其默认错误类别；protoc-gen-go-errors 据此生成 Reason()/Code()。
  google.rpc.Code error_default_code = 51001;
}

// 枚举值级扩展：错误类别。
extend google.protobuf.EnumValueOptions {
  // 错误原因对应的错误类别，覆盖枚举的默认类别。
  google.rpc.Code error_code = 51002;
}

// 字段级扩展：敏感级别。
extend google.protobuf.FieldOptions {
  // 字段的敏感级别，供审计记录脱敏、日志脱敏与默认响应裁剪使用（ADR-0028）。
  Sensitivity sensitivity = 51003;
}

// Sensitivity 是字段的敏感级别。
enum Sensitivity {
  // 未指定，按普通字段处理。
  SENSITIVITY_UNSPECIFIED = 0;
  // 机密：口令、密钥、令牌、私钥等。任何审计、日志、事件中都只能输出固定掩码 "******"。
  SENSITIVITY_SECRET = 1;
  // 个人信息：手机号、邮箱等。审计与日志中做部分掩码（保留首尾少量字符）。
  SENSITIVITY_PII = 2;
}

// PrincipalType 是调用主体类型。
enum PrincipalType {
  // 未指定。
  PRINCIPAL_TYPE_UNSPECIFIED = 0;
  // 控制台用户（JWT 认证）。
  PRINCIPAL_TYPE_USER = 1;
  // 开放平台应用（AK/SK 签名认证）。
  PRINCIPAL_TYPE_APP = 2;
  // 平台内部服务（服务身份令牌）。
  PRINCIPAL_TYPE_SERVICE = 3;
  // 设备（HTTP / CoAP 设备令牌）。
  PRINCIPAL_TYPE_DEVICE = 4;
}
```

- **API-120 必须**：权限码格式为 `{模块}:{资源}:{动作}`：模块为领域名（`device`）；资源为资源单数的 lowerCamelCase（`device`、`deviceGroup`）；动作取 `read`（Get、List 等只读方法）、`create`、`update`、`delete`，自定义方法用其动词（`disable`、`resetSecret`、`import`）。例如 `device:device:read`、`device:device:disable`。
- **API-121 必须**：每个 RPC 都声明 `(iot.common.v1.auth)`，且属于以下三种形态之一：
  1. **权限码方法**（默认）：设置 `permission`；
  2. **匿名方法**：设置 `allow_anonymous: true`（登录、获取 JWKS、设备动态注册等），proto 注释写明理由并经评审；
  3. **本人自助方法**：只作用于调用者本人（注销自己的会话、查看与修改本人资料和口令等），任何已认证用户——包括没有任何角色的用户——都必须能执行，用权限码表达会要求把它加进每个角色、漏配即无法自助。此时 `permission` 为空、`allow_anonymous` 为 false，**必须**显式声明不含 `PRINCIPAL_TYPE_SERVICE` 的 `principal_types`，biz 只从认证主体取操作对象、不接受请求中的目标标识，proto 注释写明理由并经评审（如 iam 的 `AuthService.Logout`、`AccountService`）。

  只供服务间调用的方法另设 `internal: true`。需要限定调用主体类型时设置 `principal_types`；为空时 `internal` 方法只允许 `SERVICE`，其他方法只允许 `USER` 与 `APP`（服务主体调用非 internal 方法必须显式声明 `PRINCIPAL_TYPE_SERVICE`）。
  IAM 的登录前匿名方法限于 `AuthService` 的登录、验证码、刷新、过期改密、第二步及外部身份登录流程。本人绑定验证器或关联外部身份只接受未代租户的用户会话，不从请求取用户 ID。`iot.iam.egress.v1.InternalService` 仅接受 iam 以专用密钥签发、受众为 `iot-internal-iam-egress` 的 SERVICE 身份，逐方法核对权限且不得经 apigw 暴露（[ADR-0063](../adr/0063-mfa-and-external-identity.md)）。
- **API-122 必须**：未声明 `auth` 的方法一律拒绝（`PERMISSION_DENIED`，grpcx 的安全默认；健康检查与反射服务已内置为匿名）；缺少或无效凭据返回 `UNAUTHENTICATED`；`internal` 方法拒绝非服务主体调用。每个服务都执行这些检查（零信任），apigw 另外不对外暴露 `internal` 方法。
- **API-123 必须**：数据范围与对象级权限（BOLA）无法用权限码表达，必须在 service/biz 中校验，见 [安全规范](security.md)。
- **API-124 必须**：变更类操作设置 `audit: true`；审计事件通过 outbox 发往 `AUDIT` 流，包含变更前后值（敏感字段脱敏），由 iam 统一存储。例外见 [安全规范](security.md) SEC-120。

## 15. 版本与兼容

- **API-130 必须**：包名带主版本（`v1`）；同一主版本内只允许向后兼容的变更，由 `make lint-breaking`（`buf breaking`，`FILE` 规则集，基线为 `main` 分支）守护。
- **API-131 必须**：删除字段时用 `reserved` 保留字段号与字段名；字段号、字段类型、JSON 名称一经发布不得修改。
- **API-132 必须**：废弃字段、方法、枚举值时标注 `deprecated = true` 并在注释中写明替代方案与计划移除的版本；至少保留两个次版本。
- **API-133 必须**：不兼容的变更引入新的主版本包（`iot.device.v2`，路径 `/api/v2/...`），新旧版本并行一段时间。

| 变更 | 是否兼容 |
|---|---|
| 新增方法、消息、可选字段、枚举值 | 兼容（客户端须容忍新枚举值） |
| 新增必填字段、修改字段类型或字段号、重命名字段（JSON 名称变化） | 不兼容 |
| 删除字段、方法、枚举值 | 不兼容（只能废弃） |
| 收紧校验规则（如缩短最大长度） | 语义不兼容，需评审并在改动记录中说明影响 |
| 改变默认行为（如默认排序、默认过滤） | 语义不兼容，buf 检测不到，评审重点关注 |

## 16. grpc-gateway 映射

- **API-140 必须**：HTTP 映射写在 proto 的 `google.api.http` 注解中，不使用外部 YAML 映射文件；路径统一以 `/api/v1` 开头。
- **API-141 必须**：Create、Update 的 `body` 指向资源字段（`body: "device"`）；自定义方法用 `body: "*"`；GET、DELETE 不带 body，其余参数通过查询串传递。
- **API-142 必须**：流式 RPC 不经 apigw 暴露；实时数据走 push 服务的 `GET /api/v1/realtime/ws`（WebSocket）与 `POST /api/v1/realtime/sse`（SSE），由 Ingress 按前缀 `/api/v1/realtime/` 直接转发。帧以 proto 消息定义（`iot.push.v1`）、按 protojson 编码，受 buf breaking 与 protovalidate 约束；两个端点不是 RPC，不进入聚合 OpenAPI，也没有 `auth` 注解，授权规则见 [push 设计](../design/push.md) §5.3、§5.4。
  - P3 另按 [ADR-0052](../adr/0052-p3-access-and-isolation.md) 登记 `GET /ws/v1/ruleSubscriptions/{subscription_id}/groups/{group_id}`，Ingress 精确路由到 rule-eval 的 WSS 监听器。APP 先经 apigw 签名请求换取 30 秒单次票据。连接升级后 3 秒内只接受 `open` 首帧，拒绝 URL 凭据。连接最长 5 分钟，受不超过 5 秒的权限租约和密钥截止约束。逐操作复核权限，撤权停写。帧按 `iot.rule.v1` 的 protojson 定义，同受兼容和校验门禁。
  - 只有握手和帧不进入 OpenAPI。签票、HTTP 拉取、续租和确认均走带权限注解的北向 RPC。推送客户端不共享消费位置。见[订阅设计](../design/rule-sink.md) §9 和[接入设计](../design/p3-integration.md) §5。
- **API-143 必须**：网关只转发白名单内的请求头（`pkg/httpx.IncomingHeaderMatcher`），其余一律丢弃（例如伪造的 `Grpc-Metadata-X-Iot-Principal` 头）；apigw 另在出站 gRPC 拦截器中只保留白名单 metadata（`x-iot-principal`、`x-request-id`、`accept-language`、`if-match`、`x-iot-client-ip`、`x-iot-user-agent`），grpc-gateway 自行追加的 `authorization`、`x-forwarded-for`、`x-forwarded-host` 不出站（apigw 设计第 8.3 节）：

  | HTTP 头 | 处理 |
  |---|---|
  | `Authorization` | apigw 校验 JWT / AK-SK 后不再透传，改为向后端传递短期内部主体令牌（metadata `x-iot-principal`，有效期 60 秒） |
  | `X-Request-Id` | 转为 metadata `x-request-id`；缺失时由网关生成；响应中原样返回 |
  | `Accept-Language` | 转为 metadata `accept-language`，用于错误消息本地化 |
  | `Idempotency-Key` | 由 apigw 统一处理（第 10 节 API-82），不转发 |
  | `If-Match` | 转为 metadata `if-match`，作为 etag 的另一种传递方式（第 6 节） |
  | `X-Tenant-Id` | 只对平台管理员有效，apigw 校验后改写内部主体的租户（API-16），不转发 |
  | `X-Forwarded-For` 等转发类头 | 只用于 apigw 还原客户端 IP（SEC-67），经 metadata `x-iot-client-ip` 传递，原头不转发 |
  | `Grpc-Timeout`、`X-Http-Method-Override` | 删除；截止时间由 apigw 配置决定，方法不可覆盖 |
  | `traceparent`、`tracestate` | 由 OpenTelemetry 传播器处理（apigw 不续接客户端的 `baggage`） |

- **API-144 必须**：网关使用 `pkg/httpx.GatewayOptions` 提供的统一错误处理器与路由错误处理器输出统一错误体（见 [错误码规范](error-codes.md)），并通过 `httpx.BodyLimit` 等中间件设置请求体大小上限与超时。

## 17. OpenAPI

- **API-150 必须**：OpenAPI 由 protoc-gen-openapiv2 从 proto 生成到 `api/gen/openapi`（每个 proto 文件一份 `*.swagger.json`，选项 `json_names_for_fields=true`、`openapi_naming_strategy=fqn`、`disable_default_errors=true`、`expand_slashed_path_patterns=true`（`{name=users/*}` 展开为 `users/{user}`，不同资源的路径在聚合文档中不冲突）），与 Go 生成代码一起入库；`make check-generated` 重新生成并检查无差异（CI 使用）。
- **API-151 必须**：apigw 聚合各服务的 OpenAPI 文档并提供 Swagger UI；文件级 `openapiv2_swagger` 选项声明标题、版本与安全方案（Bearer JWT、AK/SK 签名）。
- **API-152 必须**：proto 注释就是 API 文档，注释要说明业务含义、取值范围、错误场景；禁止在 OpenAPI 文件上手工修改。
- 已知限制：protoc-gen-openapiv2 只能输出 OpenAPI 2.0（Swagger）；需要 OpenAPI 3 时在发布流程中转换，不改变 proto 事实来源。

## 18. 新增 API 检查清单

- [ ] 资源名、集合 ID、资源类型符合第 3 节；方法符合第 4 节
- [ ] 每个元素都有中文注释；每个字段都有 `field_behavior`
- [ ] 请求字段有 protovalidate 规则，资源消息中 Create 必填的字段按 API-113 处理零值；List 支持分页；写操作支持 `request_id`；可并发修改的资源有 `etag`
- [ ] 每个 RPC 声明 `(iot.common.v1.auth)` 并属于 API-121 的三种形态之一；变更类操作 `audit: true`
- [ ] 新的错误场景在 `errors.proto` 中定义 reason（见 [错误码规范](error-codes.md)）
- [ ] `make lint-proto`（含 api-linter）、`make lint-breaking` 通过；豁免都有理由
- [ ] `make proto` 后生成代码与 OpenAPI 已提交，`make check-generated` 无差异
- [ ] 设计文档的 API 章节已更新
