# 0244 P3 规则、告警、通知与配套服务契约

| 项目 | 内容 |
|---|---|
| 编号 | 0244 |
| 日期 | 2026-12-27 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [P3 详细设计](design/p3.md)、[共享契约](design/p3-contracts.md)、[P2 合入状态](0243-p2-merge-open-verification.md)、ADR-0049～0053 |

## 一、计划

### 1.1 背景与目标

以合入后的 P2 主线 4f507cd 为基线，先确定 P3 的服务接口、消息类型与授权语义，保证各端能够使用同一组生成代码联调。保留 0243 所列 P2 未验证项。

### 1.2 范围

- 做：规则、告警、通知、转发与订阅、调度、分析、身份、设备、指令、脚本、推送的协议增量，校验、权限、错误码、样本与生成物。
- 不做：本记录不启动实际派发，各服务分别记录实现与验证。本轮按要求不压测。

### 1.3 方案要点

逐个核对现存字段号、调用方与路由。旧输入缺证时不获得 P3 新能力。按领域维护 proto，集中生成 Go、网关、OpenAPI 与错误文档，核查所有描述符及兼容性。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 新增 rule、alarm、notify，扩展 P2 调用边界 |
| API / proto | 北向资源及内部服务增量 |
| 数据库 / 迁移 | 本记录无迁移 |
| 事件契约 | 资格、因果、调度与来源证明，告警、通知、转发、订阅、归档与安全样本 |
| 配置 / 部署 | 新接口随服务和权限部署启用 |

### 1.5 风险与回滚

旧写者缺字段不能判为已授权或完整。先升级读者，未完成联调时不开放入口。回退保留已发布字段号与存量消息。

### 1.6 验证方式

核对代码基线和工具，执行协议生成与检查、对 main 的 breaking 检查、样本回归及 make ci。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `api/proto/iot/{alarm,rule,notify}/v1/*.proto`、`api/proto/iot/{command,data,device,event,scheduler}/v1/` 下的内部服务、数据分析与导出、范围、事件、计划和日历协议 | 50 份新增协议，含资源、权限、校验和服务边界 |
| 新增 | `api/gen/{go,openapi}/iot/`、`api/testdata/events/*.binpb`、`api/p3_{contract,events}_test.go`、本记录 | 151 个新生成文件、22 份事件样本和跨版本读取测试 |
| 修改 | `.gitattributes` | 将 binpb 样本标为二进制，避免文本换行转换损坏线格式 |
| 修改 | `api/proto/iot/{command,data,device,event,iam,product,push,scheduler,script}/v1/`、`api/gen/{go,openapi}/`、`api/events_sample_test.go`、`docs/api/error-codes.md` | 扩展 16 份现有协议，同步生成代码及错误目录 |
| 修改 | `services/{command,data,device}/internal/{biz,service}/errors.go`、`services/data/internal/service/errors_test.go`、`services/{device,iam}/server/authorizer_test.go` | 对齐领域原因和内部调用者方法清单 |
| 修改 | `services/iam/internal/data/catalog/{catalog_test.go,menus.yaml,role_templates.yaml}`、`services/iam/internal/biz/user_{helpers,state,write}_test.go` | 登记新增权限，校验目录与协议一致，使用有效权限夹具 |
| 修改 | `services/push/internal/service/frame{,_test}.go` | 未装配新复核逻辑时明确拒绝三种新增实时订阅 |
| 删除 | 无 | 保留既有方法与字段号 |

### 2.2 与计划的偏差

全量静态检查要求穷举新增推送枚举，旧服务在协议先行期间显式拒绝这些类型。对应服务启用订阅时再开放。权限目录及已有服务的错误映射随协议一同更新，使本次提交可独立构建并通过目录核对。

### 2.3 验证结果

- 在隔离工作树以 `4f507cd` 为基线执行 `make proto`、`make -j2 lint-proto lint-breaking BREAKING_BRANCH=main`，全部通过。错误目录包含 207 个全局唯一原因。
- `go test -race -count=1` 对 api、IAM 目录与调用者、device 调用者、push 帧和既有管道夹具定向回归通过。首次全量检查中出现过的 `TestWriterTraceEviction` 失败在单独复验及后续全量检查均未复现。
- `make ci BASE=main` 通过，覆盖率为 pkg 96.13%、protocol 98.84%、sdk 95.66%，所有业务层达到门槛。新增订阅拒绝测试后，纳入门禁的变更行 3/3 均覆盖。541 个 Mermaid 图、改动记录、密钥扫描通过。

### 2.4 遗留问题与后续事项

服务逻辑、权限校验、存储、出站隔离和端到端联调由 0245～0258 分项交付。此处仅验证契约及旧服务兼容性。未执行压测，未改变 0243 的未验证结论。
