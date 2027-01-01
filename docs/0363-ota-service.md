# 0363 OTA 服务基础与本地部署

| 项目 | 内容 |
|---|---|
| 编号 | 0363 |
| 日期 | 2027-01-01 |
| 阶段 | P4 批次 2，OT-4 与 OP-1 的 OTA 部分 |
| 状态 | 已完成 |
| 关联 | [OTA 设计](design/ota.md)、[运维](design/p4-operations.md)、ADR-0062 |

## 一、计划

### 1.1 背景与目标

在独立的 OTA 单元启动数据库迁移、认证、审计、选主和健康检查，给升级包与设备模块建立受租户隔离的存储。

### 1.2 范围

覆盖 OT-4 和 Compose 服务、账号、端口。固件上传、下载、设备消息、升级派发和清理按后续任务接入。清理账号由 PG4-04 统一建立。

### 1.3 方案要点

复用 app、gRPC、数据库、选主与 outbox 组件。OTA 的 SERVICE 密钥和包签名密钥独立。迁移约束与列授权依据 OTA 第 8 节。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | ota、iotctl |
| API / proto | 沿用 OT-1 契约 |
| 数据库 / 迁移 | 现有 iot_ota 库建立业务表和共享表 |
| 事件契约 | 复用审计、选主和 outbox |
| 配置 / 部署 | 独立 NATS 口令和签名密钥，回环端口 19036、19136 |

### 1.5 风险与回滚

缺少口令、签名密钥不配对、租户策略错误会影响上线。回退时停用 ota，保留数据库和新增角色。

### 1.6 验证方式

使用 OTA 主题模型、配置单测、数据库和消息集成验证启动、异常、角色隔离和选主。整批合入后验证部署和全仓检查。

## 二、实际改动

### 2.1 变更文件

- `services/ota` 的启动和迁移命令分别读取运行期、迁移配置。按 kid 检查固件和服务密钥，核实公私钥匹配与轮换时仅公布的公钥。应用池、平台池与 NATS 均纳入就绪检查。选主后将租约取得和结束写入发件箱，继任者投递退出时的审计。
- OTA 迁移建立升级包、任务关联、模块、租户用量和长任务五张强制 RLS 的租户表，限制应用账号的修改权限，平台账号只读候选列。[PG-28](standards/database-postgresql.md) 登记平台扫描范围。按 PG-57 对 TTL、尝试次数、步骤和包数量的四处上限分别说明约束。升级包 `ext_data` 的 4 KiB 限制按 API 原文判断，库内只校验对象类型，避免用 jsonb 重排后的长度改变协议含义。
- `pkg/mq/outbox` 允许单独创建发件箱，保留其他服务使用的完整建表语句。`apps/iotctl` 将 ota 纳入隔离记录重排命令与测试。
- `configs/ota.yaml`、Makefile、Compose、NATS 和 Prometheus 接入 OTA 服务、独立迁移作业、权限、密钥、端口和指标。验收使用 [0362 的本地 P4 材料](0362-iam-egress.md)，签名密钥使用独立的 `ota202601`。本地压测部署两个副本，在 Compose 内连接三台 NATS。
- 沿用工作区已选版本。OTA 模块直接使用 goose（MIT）执行迁移、NATS Go（Apache-2.0）和 gRPC（Apache-2.0）核对选主及健康状态、testify（MIT）编写测试。运行 `make tidy MODULE_DIRS=services/ota` 同步依赖。

### 2.2 与计划的偏差

按 OTA 服务设计，设备请求用业务状态去重，无需创建 `mq_inbox`。关闭发件箱组件的收件箱清扫。清理账号由 PG4-04 初始化，口令只挂载给服务。OT-11 接入清理任务前不建立清理连接。

### 2.3 验证结果

- `make tla SPEC=ota` 通过。复用已有租约与发件箱提交语义。
- `make lint-sql` 核对 95 份 SQL，只有已有的 25 个发现。真实 PostgreSQL 的迁移测试覆盖重复执行、回退重建、五张租户表的隔离、列权限、签名状态、占用和计数反例。单独运行该包的竞态集成测试覆盖率 91.3%。`TestSchemaEmbedded` 通过，并用 `cmp` 确认现有服务使用的完整 DDL 字节不变。
- 独立审查发现只公布公钥的轮换项缺少开发指纹检查。`TestPublishedDevelopmentKey` 修复前因加载开发公钥未报错而失败。为公钥添加密钥校验标签后，预发布和生产均拒绝命中的公钥，去掉该指纹后可正常加载。`make test-focus PACKAGES='services/ota/conf services/ota/server apps/iotctl/internal/outboxops'` 通过。
- `make test-integration MODULES='services/ota'` 通过。双副本连接真实 NATS 与 PostgreSQL，缺少 AUDIT 流时拒绝启动，正常时 gRPC 健康检查成功，首个副本退出后另一副本接管租约并发布结束审计。修复指纹检查后运行 `make test-integration MODULES='services/ota apps/iotctl'` 通过，OTA 模块语句覆盖率 88.6%。iotctl 验证 OTA 发件箱重新排队。两组 `make lint-staged` 静态检查均为 0 项。
- `bash -n deploy/compose/smoke.sh` 通过。为单独核对改动涉及的两类编排，运行 `go test -race -count=1 -tags helm -run '^TestCompose(MigrationAccess|ClusterConfig)$' ./test/helm` 通过。用例验证签名私钥和迁移密钥分离、端口回环绑定、负载环境副本与消息地址。
- 接入 PG4-04 的清理口令配置后，使用 `9f2b4f30` 的配置类型重新执行服务与配置包定向测试、暂存差异静态检查，并在合并两份编排和用例后复测上述两个 Compose 用例，全部通过。
- 合入批次分支后，OTA 模块全部集成、受影响包单测、`make lint-sql`、`make lint-arch` 与 `make lint-helm` 复跑通过。
- 批次复核后，`iotctl migrate all` 的服务清单加入 ota，NATS 授权表登记 `OTA_PERMISSIONS`，冒烟增加升级事件和固件校验任务两条发布授权的正例。

### 2.4 遗留问题与后续事项

整批验证统一运行部署、全仓集成、安全检查和完整 CI。业务路由与调用方按 OT-5 至 OT-9 逐项接入，Chart 部署归 OT-14。本次不开放升级。
