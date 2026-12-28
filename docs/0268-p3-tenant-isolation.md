# 0268 P3 租户表隔离和平台任务审计

| 项目 | 内容 |
|---|---|
| 编号 | 0268 |
| 日期 | 2026-12-27 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [数据库规范 PG-27～29](standards/database-postgresql.md)、[P3 运行设计](design/p3-operations.md)、0246～0254 |

## 一、计划

### 1.1 背景与目标

P3 新增多组服务表和跨租户后台任务。逐表核对真实角色在缺少租户上下文和切换租户时的行为，确保受限列权限、策略与业务审计覆盖实际工作流。

### 1.2 范围

- 做：服务增量表的 PostgreSQL 集成测试、平台候选任务审计与登记，补齐本次交付发现的隔离缺口。
- 不做：压力测试、全库历史数据变更、生产操作或外部投递。

### 1.3 方案要点

以测试容器中的实际迁移和登录角色检验权限。用含合法数据的表验证跨租户读写、漏设上下文和连接复用，限制平台读取列。按登记的租约周期或逐轮记录执行主体、范围、时间和结果，保留失败路径。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | scheduler、IAM、device、pki、command、data、rule、alarm、notify 及共享测试支持 |
| API / proto | 不新增公开方法 |
| 数据库 / 迁移 | 验证真实 PostgreSQL 策略和列授权，涉及修正时仅追加迁移 |
| 事件契约 | 沿用业务审计格式 |
| 配置 / 部署 | 不改变生产配置，按需补运行说明 |

### 1.5 风险与回滚

避免用 owner 或平台池代替应用登录验证。隔离测试使用独立容器。异常时暂停对应后台任务，保留审计证据并向前修复权限。

### 1.6 验证方式

按服务运行带 integration 标签的真实双租户测试和审计单测，核对分区与实际角色，再运行 make ci。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/testutil/tenant_{,probe_,row_}integration.go` | 逐表隔离测试助手，按真实登录核对跨租户读写、漏设上下文、连接复用、分区和列授权 |
| 新增 | `services/{alarm,command,data,device,iam,notify,pki,rule,scheduler}` 下的 `*tenant_isolation*_integration_test.go` | P3 新增租户表与物理分区的样本和权限断言 |
| 新增 | `services/data/internal/data/pg/inspection_audit.go`、`services/data/server/scan*.go`、`services/iam/server/security_sample_integration_test.go` | 降采样、前缀、清理、巡检与登录安全采样的扫描审计及测试 |
| 修改 | `services/data/{internal/biz/inspection,internal/data/pg,server}`、`services/iam/{internal,server}` | 按实际执行周期记录开始、结束、计数、失败和失租 |
| 修改 | `services/iam/internal/data/migrations/migrations.go` | 前滚收回安全样本表的默认授权，只保留采样、核对和清理所需的列 |
| 修改 | `pkg`、九个服务及 `apps/simulator`、`services/{apigw,push,script}` 的 `go.{mod,sum}` | 随测试助手登记间接依赖 |
| 修改 | `docs/design/{iam,p3-data}.md` | 登记扫描范围、周期、主体和审计内容 |
| 删除 | 无 | 未移除既有策略 |

### 2.2 与计划的偏差

- IAM 平台登录会继承建库时的默认授权，可读安全样本表。追加迁移 20261227052301 收回，已执行的旧迁移不改写。
- 每日巡检原先只记录登记与完成，现在失败和过期接管也留下审计。
- PostgreSQL 在未设租户且无表权限时，可能先报租户空值转换错误。助手允许这一种结果，有租户上下文时仍必须返回权限拒绝。
- 未引入新的第三方依赖。

### 2.3 验证结果

- 九个服务分别在独立的 PostgreSQL 17.11 容器中执行带 `integration` 标签的 `TenantIsolation` 用例，全部通过。迁移文件与测试清单静态比对，P3 新增租户表均有对应样本。
- data 与 IAM 的扫描审计在真实 PostgreSQL 上核对空轮、分页、失败、失租、取消和停机补记，全部通过。
- 相关包 `golangci-lint run --build-tags=integration` 零告警。
- `make ci BASE=main` 通过，包含文档、迁移、模块边界、竞态单测和变更行覆盖率。

### 2.4 遗留问题与后续事项

进程被强制终止时，扫描审计可能只留下开始事件，由运维按轮次标识人工核对。未做压测和生产操作。
