# 0262 P3 版本交接与历史边界验收

| 项目 | 内容 |
|---|---|
| 编号 | 0262 |
| 日期 | 2026-12-27 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [阶段验收 §6、§12、§13](design/p3-acceptance.md)、[规则](design/rule.md)、[告警](design/alarm.md)、[调度](design/p3-scheduler.md) |

## 一、计划

### 1.1 背景与目标

按最终候选代码复查版本切换、缺页修复、定时数量上限和真实归档过期后的恢复。通过可复验的固定输入，区分响应成功、提交完成和实际生效。

### 1.2 范围

- 做：规则与告警换代、交接乱序、主动补尾、定时器批量 API 边界、历史证据过期和关联业务幂等回归，修正实测中发现的缺口。
- 不做：压力、吞吐或性能评测、对外投递与生产修改。

### 1.3 方案要点

使用受控业务时钟和按用例独立的真实依赖。按切点前、切点与切点后的固定输入核对选代结果、修订、提交顺序、有效动作及审计。用空闲期内的主动核对验证无后续事件时也能恢复。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | rule、alarm、scheduler、data 和联调测试 |
| API / proto | 沿用当前接口和既有批次上限 |
| 数据库 / 迁移 | 使用独立测试库，沿用当前迁移 |
| 事件契约 | 验证已有顺序、来源、缺口和版本语义 |
| 配置 / 部署 | 仅测试容器使用缩短的保留期，常规保留期不变 |

### 1.5 风险与回滚

测试必须指向独立容器，不能修改已有流、集群或演示项目。遇到语义冲突先保留样本和实得结果。若业务修复需要回退则暂停新增义务，保留已有提交记录。

### 1.6 验证方式

运行固定向量、批次数量边界、真实消息和数据库定向集成测试、静态检查及 make ci。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `services/rule/internal/biz/catalog/observation*.go` | 换版后按封口链为旧观测查找当前出口，断段只记录终态 |
| 新增 | `services/rule/internal/data/migrations/20261227050720_alarm_boundary.sql` | 告警回流进度增加起始界限固定时刻 |
| 新增 | `services/rule/internal/data/{handover_matrix_catalog*,workflow/handover_matrix_*}_integration_test.go`、`biz/catalog/alarm_start_test.go` | 切点前后选版、告警回流补尾与隔离、定时证据过期和激活等待 |
| 新增 | `services/alarm/internal/data/handover_matrix*_integration_test.go`、`services/scheduler/server/handover_matrix_timer_integration_test.go` | 告警换代交接、定时器批量登记和取消的边界 |
| 新增 | `test/integration/p3/{security_*,handover_matrix_archive*}_integration_test.go` | 五类安全告警、归档原件自然过期后的核销与补发 |
| 修改 | `services/rule/internal/biz/{catalog,workflow}`、`internal/data/workflow` | 区分输入选版与提交修订，固定首次启用界限，隔离和证据过期在提交后计数 |
| 修改 | `services/rule/internal/observe/metrics.go` | 阻断原因增加告警历史断档和定时证据过期 |
| 修改 | `docs/design/rule.md`、`test/go.{mod,sum}` | 说明旧观测结算与起始界限，登记联调依赖 |
| 删除 | 无 | |

### 2.2 与计划的偏差

- 切点前收到、封口后才处理的观测原先会因旧修订已封闭而反复重试。现在沿封口链核对授权、成员和状态段，兼容时在当前修订提交，断段时记录后结束。
- 告警回流原先总从序号 1 开始，历史已清理的租户首次启用即被隔离。现在先取权威末号作为起点，固定之前不激活由告警变化触发的版本。已有进度的租户沿用原前缀。
- 告警流水回退到已处理序号之前时同样隔离。隔离与定时证据过期只在事务提交后计数一次。
- 联调依赖通过 `test` 模块引用服务包，未引入新的第三方依赖。

### 2.3 验证结果

- `TestHandoverMatrixCatalog` 覆盖切点为 299、300、301 秒的五种提交顺序，每轮恰好一次开警。`TestHandoverMatrixCatalogBacklog` 验证封口后处理的旧观测。
- `TestHandoverMatrixAlarm` 与 `TestHandoverMatrixAlarmStart` 覆盖乱序、重复、末条丢失、保留期清理、首次启用、并发漏接和流水回退。`TestHandoverMatrixTimerProof` 验证满 24 小时才阻断且只计数一次。
- 告警换代 7 个场景、四类定时器的 1、8、500、501 项边界、归档原件自然过期后的补发与核销均通过。以上均使用真实 PostgreSQL、NATS 等容器并带竞态检测。
- 规则模块全量集成测试与 `golangci-lint run --build-tags=integration ./...` 通过。
- `make ci BASE=main` 通过，包含文档、迁移、模块边界、竞态单测和变更行覆盖率。

### 2.4 遗留问题与后续事项

被隔离的告警回流须按运行手册核对原始流水后人工恢复，不提供自动跳号。未做压测。
