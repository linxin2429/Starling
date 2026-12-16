# 0076 P1 PKI 设计与证书契约

| 项目 | 内容 |
|---|---|
| 编号 | 0076 |
| 日期 | 2026-12-16 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [总体设计](architecture/platform-design.md) §2、§5.1、§6、§10，[设备协议](protocol/device-protocol-v1.md) §2.7，[device](design/device.md) D-N-19、D-N-23，[P0 交接](0021-p0-completion-handoff.md) L-25，ADR-0039（本次提议） |

## 一、计划

### 1.1 背景与目标

P1 尚缺证书签发和吊销。device 已提供按租户和签发者范围核实身份的内部方法，iotctl 已能离线生成并密封平台 CA。本次在服务编码前冻结 PKI 边界、证书资源、吊销事件及内部校验接口。

### 1.2 范围

- 编写服务设计、架构决策提议和接口契约，生成 Go、gRPC、网关与 OpenAPI 代码，增加校验和事件样例。
- 本次不部署服务。CA 导入与运行、网关及 IAM 目录、部署和观测各自按后续改动记录落地。在线轮换、租户 CA、JITP 属于 P4。

### 1.3 方案要点

- 平台 CA 由运维工具初始化。签发服务只使用中间 CA，设备证书指纹绑定不可变设备 ID。按申请者数据范围解析 CN，拒绝禁用、不可见和不存在的设备。
- 支持设备 CSR 和显式选择的平台代生成。代生成的设备私钥只随首次响应交付。吊销先在租户事务内提交，内部指纹核验读取权威状态，CRL 与事件供接入服务同步。
- 逐一审查身份、越权、密钥、重放、并发、容量、授权和恢复路径。ADR 按仓库约定保持提议状态，记录必须由所有者评审的事项。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 明确 pki、device、apigw、iam、connector、iotctl 边界 |
| API / proto | 增加 `iot.pki.v1`、错误原因、生成物 |
| 数据库 / 迁移 | 设计租户证书、平台签发材料和吊销列表，本次不运行迁移 |
| 事件契约 | 增加证书吊销的领域载荷、审计摘要和样例 |
| 配置 / 部署 | 设计权限、密钥装配和启动顺序，运行配置不变 |

### 1.5 风险与回滚

避免把同名设备当成同一身份，避免把 CA 私钥或代生成的设备私钥写入审计、日志、幂等缓存和持久化响应。接口未发布时可整体撤回新增文件，发布后只能兼容增加字段和方法。

### 1.6 验证方式

执行 `make generate`、`make lint-proto`、`make check-generated`、API 包测试、事件解码、生成物与文档检查、`make ci`。核对每个方法的校验、HTTP 映射、权限与敏感性，确认内部方法不暴露北向。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 内容 |
|---|---|---|
| 新增 | `docs/0076-pki-design-and-contracts.md`、`docs/design/pki.md`、`docs/adr/0039-pki-device-certificate-binding.md` | 计划、服务设计与 MADR 提议 |
| 新增 | `api/proto/iot/pki/v1/{device_certificate_service,internal_service,errors,events,audit}.proto` | 证书资源、五个外部和两个内部方法、六个错误原因、吊销载荷和审计摘要 |
| 新增 | `api/gen/go/iot/pki/v1/*.pb.go`、`api/gen/go/iot/pki/v1/device_certificate_service.pb.gw.go`、`api/gen/openapi/iot/pki/v1/*.swagger.json` | 生成的 Go、gRPC、错误映射、网关和 Swagger 文件 |
| 新增 | `api/pki_contract_test.go`、`api/testdata/events/iot.pki.certificate.revoked.v1.binpb` | 授权、审计、内部边界、私钥敏感性回归与事件样例 |
| 修改 | `api/events_sample_test.go`、`docs/api/error-codes.md`、`docs/standards/messaging-nats.md`、`docs/adr/README.md` | 登记样例、错误、主题、后续消费者和 ADR |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

- 设计自查后按 API-17 使用 `google.protobuf.Duration` 表达证书有效期，按管理列表规范将分页上限统一为 500。内部调用以 `ResolveCertificateRevocationList` 表达按签发 CA 生成签名列表。集合级 `:issue` 与 `:generate` 按 API-20 保持简短路径，在方法注释中写明 AIP 检查例外。
- 同名设备问题按不可变设备 ID 处理，采用连接时核实原绑定的方案。服务端代生成仅给本租户用户，平台 CA 私钥和设备私钥的生命周期分开。CRL 覆盖同一签发者所有吊销记录，禁止按租户截断列表。
- 本次沿用已有依赖。ADR 和接口保留评审状态，不代表仓库所有者或架构组签署。

### 2.3 验证结果

| 命令或检查 | 结果 |
|---|---|
| `make generate`、`make lint-proto`、`make lint-breaking` | 通过。重复生成比对暂存内容无差异，103 个错误原因全局唯一，现有接口未发生不兼容修改 |
| `cd api && go test -run TestEventSamples -update-event-samples`、`go test -race -count=1 ./...`、`golangci-lint run ./...` | 通过。新增一份二进制事件样例，旧样例不变，方法授权和敏感性测试通过 |
| 运行时 protovalidate 与 OpenAPI 文件抽查 | 7 类合法请求通过，10 个错误请求均被拒绝。外部文档有 5 条路径，内部方法无路径。ADR 和设计文档相对链接均存在 |
| `git diff --cached --check`、`scripts/check-change-record.sh --staged`、`gitleaks git --staged --redact --no-banner` | 通过 |
| `make ci` | 通过。305 张 Mermaid 图、竞态单测、现有模块覆盖率和密钥扫描均通过。本次生成代码不计变更行覆盖率 |

### 2.4 遗留问题与后续事项

服务代码、IAM 与网关登记、部署观测和真实签发验收按设计 §15 分项提交。P2 连接端在认证时需要比较指纹绑定的设备 ID 和当前设备 ID。ADR-0039 待仓库所有者和架构组评审。
