# 0324 升级业务模块的 Go 依赖

| 项目 | 内容 |
|---|---|
| 编号 | 0324 |
| 日期 | 2026-12-29 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | Dependabot #27，[依赖管理规范](standards/dependency-management.md) DEP-22、DEP-43、DEP-46，[API 规范](standards/api-design.md) API-31，[设备 SDK](design/device-sdk.md) |

## 一、计划

### 1.1 背景与目标

Dependabot #27 在五个模块中升级 40 项依赖。`paho.golang` 0.24.0 改了会话接口，设备 SDK 编译失败，依赖它的六个作业随之失败。目标是适配新接口，把同一版本同步到全部模块，并确认升级带来的行为变化。

### 1.2 范围

- 做：全部业务模块的依赖版本，SDK 适配，受影响行为的测试与规范说明。
- 不做：开发工具（见 0323），Compose 镜像（见 0321），`docs/security/go-licenses.tsv` 发布快照。

### 1.3 方案要点

- `AddToSession` 改为返回由会话持有的响应通道。会话过期时间为零时，Paho 在断线时送出零值响应并关闭通道，SDK 把它归为 `ErrLost`。服务端在 CONNACK 中延长会话过期时间时，Paho 保留在途表，不送出响应，因此仍须同时等待连接结束。
- 逐项核对主要依赖的发布说明，结论如下。

| 依赖 | 版本 | 与本仓库有关的变化 |
|---|---|---|
| `grpc-gateway` | 2.33.0 → 2.35.0 | 修复 Content-Type 解析的内存放大。REST 查询参数和路径参数的解析更严格，见 1.4 |
| `pgx` | 5.12.0 → 5.14.1 | 修复四个安全问题。5.14.1 晚于 Dependabot 的提案，修复 simple protocol 的一处 SQL 注入，直接采用。规则 sink 使用 `verify-full`，不受 `verify-ca` 变化影响 |
| `nats.go` | 1.55.0 → 1.56.0 | 收紧 TLS 判定。本仓库启用 TLS 时已使用 `nats.Secure`，没有比较 `ErrSecureConnWanted` |
| `nats-server` | 2.15.2 → 2.15.4 | 仅嵌入测试，与 0321 的镜像版本一致 |
| `golang-jwt` | 5.3.1 → 5.4.0 | 拒绝含换行的令牌。`MapClaims` 的变化不涉及本仓库 |
| `paho.mqtt.golang` | 1.5.1 → 1.5.2 | 报文校验更严格 |
| OpenTelemetry | 1.47.0 → 1.48.0 | SDK 默认资源改用 semconv 1.45.0，与仓库的 1.43.0 冲突，`pkg/otelx` 会丢弃默认资源。改为沿用默认资源的 schema，在其上追加平台属性。gRPC span 的 `rpc.response.status_code` 改名为 `rpc.status_code`，仓库内没有引用。端点与 TLS 由代码显式设置，不受环境变量优先级变化影响 |
| `go-redis` | 9.23.0 → 9.24.1 | 连接被拒绝时更快返回错误，错误码与 reason 不变 |
| `go-coap` | 3.8.0 → 3.10.0 | 仅用于 LwM2M 技术验证。`AddQuery` 改为返回错误。基于 pion/dtls v3 的入口已弃用，互通结论（ADR-0021）在 v3 上得出，继续使用并注明原因 |
| `grpc`、`driver-go`、AWS SDK 等 | 次版本 | 未发现需要适配的变化。S3 客户端的序列化方式有变，由 SeaweedFS 集成测试核对 |

- 新增三个间接依赖，均为 MIT：`cenkalti/backoff/v7`（OTLP 导出器）、`pandatix/go-abnf`（Prometheus 指标格式）、`pion/dtls/v4`（仅 LwM2M 技术验证）。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 全部服务随依赖重新构建 |
| API / proto | REST 的整数查询参数和路径参数不再接受 `+1`、`010` 这类写法，返回 400，开始接受 `1e2`、`5.0`。现有接口没有浮点查询参数。`updateMask` 的路径可以使用 lowerCamelCase，原有的 snake_case 写法不变 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |
| 可观测性 | gRPC span 的状态码属性改名，仓库外按旧名查询追踪时须调整 |

### 1.5 风险与回滚

依赖数字前导符号或前导零的 REST 客户端会收到 400，仓库内的客户端和测试没有这类用法。启用 NATS TLS 且只配置一个服务端地址时，首次连接只能使用该地址。撤回本提交即可恢复。

### 1.6 验证方式

新增 SDK 用例覆盖确认、否定确认和两种断线，并以变异确认用例有效。网关掩码用例增加 `*` 与 lowerCamelCase。以集成、e2e、压测和技术验证的构建标签检查全部模块。执行 `make security` 与完整 `make ci`，合并前以 PR 的 GitHub CI 覆盖全部集成测试。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | 各模块的 `go.mod`、`go.sum` | 用 `make tidy` 的步骤同步到同一版本 |
| 修改 | `sdk/device-go/internal/transport/v5.go` | 使用会话返回的响应通道 |
| 新增 | `sdk/device-go/internal/transport/v5_test.go` | `TestPublishAwait` |
| 修改 | `pkg/otelx/otelx.go`、`pkg/otelx/otelx_test.go` | 资源属性的合并方式与断言 |
| 修改 | `test/spike/lwm2m/` | 处理 `AddQuery` 的错误，注明继续使用 dtls v3 的原因 |
| 修改 | `services/apigw/server/backends_test.go` | 掩码用例增加 `*`、lowerCamelCase 和多段路径 |
| 修改 | `CHANGELOG.md`、`docs/standards/api-design.md` | 说明参数格式与 `updateMask` 的写法 |
| 修改 | `.github/workflows/ci.yml` | 文档检查在 PR 上以 `origin/<目标分支>` 为基线，原因见 0323 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- 全部模块编译通过，带 `integration`、`spike`、`e2e`、`load` 标签的 `go vet` 没有告警。
- `TestPublishAwait` 以 `-race` 重复 20 次通过。去掉等待连接结束的分支后，「断线且服务端延长会话」超时失败。把零值响应当作成功后，「断线」失败。
- `TestSetupEnabled` 新增的断言在修复 `pkg/otelx` 之前因缺少 `telemetry.sdk.name` 失败，修复后以乱序和 `-race` 重复 3 次通过。
- `make spike-lwm2m` 通过。Maven Central 对本机返回 403，jar 从阿里云镜像下载，由 Makefile 固定的 SHA-256 校验。
- 由未参与实现的代理独立审查。SDK 的确认语义以 5 种断开方式和并发关闭做了压力验证，未发现问题。按意见修复追踪资源属性丢失，升级 pgx 到 5.14.1，并补全本记录的影响说明。
- `make security` 与完整 `make ci` 通过。

### 2.4 遗留问题与后续事项

- P8 实施 LwM2M 前，在 pion/dtls v4 上重新执行 Leshan 互通验证，再决定是否迁移。
- `docs/security/go-licenses.tsv` 是 2026-12-25 的 P2 发布快照，不含 P3 新增的入口，也不跟随本次升级。发布前须重新生成。
