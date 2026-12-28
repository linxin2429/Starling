# 0272 P4 GW-1 子设备归属与会话契约

| 项目 | 内容 |
|---|---|
| 编号 | 0272 |
| 日期 | 2026-12-28 |
| 阶段 | P4 批次 1 |
| 状态 | 已完成 |
| 关联 | [GW-1](design/p4-gateway.md)、[共享契约](design/p4-contracts.md)、[实施顺序](design/p4.md)、[ADR-0055](adr/0055-gateway-topology-and-sub-sessions.md) |

## 一、计划

### 1.1 背景与目标

让子设备的归属与连接身份能够独立核实。

### 1.2 范围

- 做：proto 追加字段、枚举与 `ListSubDevices`、`AttachSubDevices`、`DetachSubDevices` 三个北向方法的声明（含 `ConnectionTrace.gateway_id`）、错误 reason，`pkg/session` 条目一致性，`pkg/downlink` 来源与服务名，`devicesign` 从签名对象构造 `Password`。
- 不做：后续批次的业务处理、数据库迁移和上线切换。

### 1.3 方案要点

以 P4 共享契约和专题中的 GW-1 为准。保留旧字段号，补充边界校验与兼容样例，集中核对生成结果及第 9 版权限目录。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | device、connector、command、processor |
| API / proto | 增量声明，保持已发布接口兼容 |
| 数据库 / 迁移 | 无迁移 |
| 事件契约 | 设备与归属变化、吊销原因 |
| 配置 / 部署 | 无新增部署单元或开关 |

### 1.5 风险与回滚

错误来源可能导致下行错发，严格校验来源和会话一致性。在使用方启用前可回退本项变更，启用后先停用相关功能并保留已发布契约。

### 1.6 验证方式

`buf breaking` 通过，对应单测与 fuzz 通过，旧条目仍可解析。集成后执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0272-p4-gateway-contracts.md`、`api/p4_gateway_contract_test.go` | 记录本项改动，核对拓扑权限、路由、字段编号和新旧读者对追踪样例的处理 |
| 新增 | `protocol/devicesign/sub_device{,_test}.go`、`protocol/gateway/params{,_test}.go` | 解析签名对象以及拓扑、注册、登录和登出参数，检查成员数、身份、重复项与 TV-3 向量 |
| 新增 | `pkg/downlink/source_test.go` | 按下行类别验证允许来源、拒绝来源、重复头和 QoS |
| 新增 | `services/device/internal/service/topology_contract_test.go`、`services/{connector,alarm}/internal/service/gateway_contract_test.go` | 验证批量归属、节点控制、证书指纹与自动抑制的校验规则 |
| 修改 | `api/proto/iot/device/v1/{device_service,internal_service,events,errors}.proto` | 声明 3 个北向与 3 个内部 RPC，追加设备和认证字段、归属变化与解除枚举、错误 33～35 |
| 修改 | `api/proto/iot/event/v1/{trace,node_control,envelope}.proto` | 追踪携带网关 ID，限制控制原因、认证指纹的使用范围，说明通知与送达回执 |
| 修改 | `api/proto/iot/{alarm/v1/alarm_policy_service,connector/v1/device_session_service,data/v1/device_log_service}.proto` | 抑制可按网关自动匹配，设备会话与日志声明网关资源名 |
| 修改 | `api/gen/go/iot/{device,connector,data,alarm,event}/v1/`、`api/gen/openapi/iot/{device,connector,data,alarm}/v1/`、`docs/api/error-codes.md` | 更新 Go、gRPC、HTTP 转码、OpenAPI 与错误码清单 |
| 修改 | `pkg/session/{reader,session}{,_test}.go`、`pkg/session/reader_integration_test.go` | 读取时按设备键核对直连或网关代理的连接身份与代次，损坏条目报告错误并保留 |
| 修改 | `pkg/downlink/{client,serve,validate}{,_test}.go`、`pkg/downlink/{dispatch,downlink_integration_test}.go` | 发送方指定服务名，两端分别检查消息来源，处理器通过 `Source(ctx)` 取得核对后的服务名 |
| 修改 | `protocol/devicesign/devicesign.go` | MQTT 口令与 JSON 签名对象共用字段校验，只有 MQTT 入口做 URL 解码 |
| 修改 | `services/device/internal/{biz,service}/errors.go`、`services/device/server/authorizer_test.go` | 追加领域错误、英文消息和内部方法清单 |
| 修改 | `services/connector/internal/service/downlink{,_test}.go`、`services/command/internal/data/downlink.go`、`services/processor/server/pipeline.go` | 调用方声明服务名，生命周期通知只接受 device 发出的 NOTIFY，device 通知不跟踪 PUBACK |
| 修改 | `services/connector/server/{node,register_admin}_integration_test.go`、`services/connector/internal/data/management/store_integration_test.go`、`services/command/server/{access,downlink}_integration_test.go`、`services/processor/internal/data/dedup_integration_test.go`、`services/processor/server/{pipeline,timer_faults}_integration_test.go` | 集成用例使用真实格式的连接 ID 和显式服务名 |
| 修改 | `test/chaos/connector/cluster_test.go`、`test/load/connector/lab_test.go` | 读取哈希时带上设备键，核对连接身份 |
| 修改 | `services/device/server/server_integration_test.go` | 为本项新增的内部方法补合法请求，逐一验证未授权身份被拒绝 |
| 修改 | `test/internal/p3routes/{implementation,routes}_test.go` | 扩展内部方法计数，核验新方法只登记契约，既有方法必须有实现，全部方法继续通过授权矩阵 |
| 删除 | 无 | |

### 2.2 与计划的偏差

按[共享契约第 10 节](design/p4-contracts.md#10-上线顺序与开关)统一发布。下列验证覆盖本任务的完整契约。清单中的消息、内部方法及相关测试先独立提交，北向 RPC 声明、对应的转码生成物和路由断言随 [0285](0285-p4-iam-contracts-and-catalog.md) 与第 9 版权限目录一并合入。

按网关设计第 16 节的报文解析测试要求，将拓扑、注册、登录与登出共用的参数解析放入 `protocol/gateway`。原有自定义 Topic 单播与广播仍可使用 QoS0。拓扑通知需要 QoS1，device 获得写入回执后，设备 PUBACK 不再产生发往 command 的送达事件。未增加第三方依赖。

### 2.3 验证结果

- `GOMAXPROCS=8 make ci BASE=main` 通过，本批累计变更行覆盖率 99.49%。
- 在单独提交阶段，首次 `make ci` 发现原有处理器检查把 P4 新增方法当作 P3 已上线方法。增加逐个点名且双向对账的待接入清单后，通过 `go test -race -count=1 -shuffle=on ./test/internal/p3routes`。

- `make proto lint-proto lint-breaking` 通过。兼容测试沿用 TEST-37 直连追踪样例，P3 读者忽略或保留新增网关字段均符合预期。
- `go test -race -shuffle=on -count=1` 通过。范围包括 `./api/...`、`./pkg/deviceclient/...` 和 device、connector、processor、command、alarm 服务。定向 `-cover` 检查中，`pkg/session` 为 98.9%，`pkg/downlink` 为 98.3%，`protocol/devicesign` 与 `protocol/gateway` 均为 100%。
- `go test -run '^$' -fuzz <目标> -fuzztime=30s -parallel=2` 分别运行 `FuzzDecode`、`FuzzRequest`、`FuzzParseSubDevice` 和 `FuzzGatewayRequest`，全部通过。
- `go test -race -shuffle=on -tags=integration -count=1 -p=1 ./pkg/session ./pkg/downlink` 通过。真实 Valkey 集群可同时读取网关和子设备，损坏条目仍保留，真实 NATS 可区分 command、processor、device 的来源。
- 启用相同集成参数运行 `TestStack`、`TestConnectorNode`、`TestAdminDisconnectAudit`、`TestStore`、`TestValkeyAdapters`、`TestProcessorFlow`、`TestDebounceFaults`，全部通过。
- `golangci-lint run --allow-parallel-runners` 检查相关包，修正空字符串判断和长行后无告警。`git diff --check` 通过。

### 2.4 遗留问题与后续事项

GW-2 负责归属读写、事务与审计，GW-3 开通 device 的 NATS 发布权限并实现通知派发。GW-4、GW-5 和 GW-7 接入拓扑消费、子设备会话和按网关投递。设备默认模块固件版本由 OT-10 填充。批次集成时由 IA-01 汇总第 9 版权限目录并统一执行 `make ci`。
