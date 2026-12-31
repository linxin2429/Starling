# 0356 服务清理账号与部署凭据

| 项目 | 内容 |
|---|---|
| 编号 | 0356 |
| 日期 | 2027-01-01 |
| 阶段 | P4 批次 2，PG4-04 |
| 状态 | 已完成 |
| 关联 | [ADR-0067](adr/0067-cascading-purge.md)、[清理与注销 §5](design/p4-purge.md)、[部署 §3.1](design/p4-operations.md) |

## 一、计划

### 1.1 背景与目标

清理不得扩大应用权限或绕过行级安全。为 11 个数据库分别准备清理登录，在空库、存量库和重复初始化时保持账号独立。

### 1.2 范围

初始化账号和超时，投影运行凭据，核对 PgBouncer 使用的登录名。清单对应的表列授权由 PG4-05 接入，不启用清理。

### 1.3 方案要点

沿用 iotctl 的单服务锁、角色事务和凭据文件。角色不应继承其他权限或授权给其他成员。重跑不得改变已有角色口令，缺少新角色口令时必须失败。不给清理账号默认表权限，保留现有应用访问方式。本地独立生成清理口令，支持保留数据卷的升级。生产按服务单独提供。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 工具 | iotctl pg init 在 11 个库核对清理账号 |
| 数据库 | 增加登录、超时、连接与 schema 使用权 |
| 配置与部署 | 新增口令文件、Compose 挂载和 Chart 投影 |
| API 与事件 | 无变化 |

### 1.5 风险与回滚

缺少凭据或角色属性冲突时停止，核实数据库角色和文件后重跑。回退应用时保留角色并移除运行凭据。

### 1.6 验证方式

用 TLA+ 检查初始化中断与重跑。用真实 PostgreSQL 覆盖空库、旧库、角色成员冲突、越权和口令缺失，展开两种部署配置核对凭据去向。整批最终执行全仓检查。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `apps/iotctl/internal/pginit`、`internal/cli` | 逐库初始化清理登录，检查口令来源、角色属性与双向成员关系。仅预授 CONNECT 与 public USAGE |
| 新增与修改 | `Makefile`、`deploy/compose`、`deploy/postgres/init-purge.sh` | 独立生成并复用口令，启动时初始化账号和超时，逐库验证可登录 |
| 新增与修改 | `pkg/purge`、10 个服务的配置、`configs/pki.yaml`、`deploy/helm/starling`、`test/helm` | 从各自凭据文件加载清理口令，PKI 必填。隔离迁移、工具、外发和只读单元。OTA 挂载随服务交付 |
| 新增与修改 | [部署设计](design/p4-operations.md)、[PurgeRole](design/tla/purge-role/PurgeRole.tla)、[PG-03 与 PG-42](standards/database-postgresql.md)、[本地手册](ops/local-environment.md)、[运维命令](ops/iotctl.md#132-清理账号与-pgbouncer) | 登记账号、权限、超时、PgBouncer 用户、投影位置与升级步骤 |

### 2.2 与计划的偏差

本地账号放在 PostgreSQL 健康后、各迁移前的独立作业中初始化，使空卷和存量卷走同一条路径。清理口令不加入已有的 P3 来源代材料。

### 2.3 验证结果

- `make tla SPEC=purge-role` 正常配置 10 个状态，去掉属性核对、允许重置口令分别重现 Isolated、Preserved 反例。首次工具安装与本地复制重叠导致类加载失败，完成校验后重跑通过。
- `make test-focus` 指定 iotctl 的 pginit、cli 和 pki、rule、data、notify 的 conf 包通过。`make test-integration MODULES='apps/iotctl'` 通过，覆盖新建、并发初始化、旧库补建、成员关系冲突、口令保留、权限拒绝和超时。
- `make lint-focus` 静态分析 0 个问题。`make lint-helm` 五种渲染与配置用例通过，覆盖实际环境变量映射和开发材料指纹。
- 单独启动 PostgreSQL 17.11，在临时内存目录创建 14 个原有服务库，使用 SCRAM 验证新脚本。重复执行保留 11 个清理角色及凭据，错误口令、角色被赋予 BYPASSRLS 均会失败。相同库和账号下，`check_pg_timeouts` 对 67 组账号默认值的查询由逐个查询改为一次，检查总耗时从 2596 毫秒降至 426 毫秒，逐字节核对输出相同。将 device_purge 超时改为 1 分钟后能指出错误值。
- 独立审查发现 notify-egress 会接受清理口令。`TestIsolatedUnitConfig` 通过环境变量注入时，修复前得到空错误，修复后按数据库凭据拒绝。审查者核对了修复。

### 2.4 遗留问题与后续事项

外置 PgBouncer 的生产池容量及实际部署核对归 OP-3。未连接生产数据库，未打开清理。整批的全仓集成、全栈冒烟和完整 CI 由最后一轮记录。
