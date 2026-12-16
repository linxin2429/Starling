# 0080 补齐 iotctl 分库与最小权限初始化

| 项目 | 内容 |
|---|---|
| 编号 | 0080 |
| 日期 | 2026-12-17 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [P0 交接 L-22](0021-p0-completion-handoff.md)、[PG-01 至 PG-05、PG-42](standards/database-postgresql.md)、[0077](0077-pki-service.md) |

## 一、计划

### 1.1 背景与目标

交付可在本地已有集群和独立新集群上使用的数据库初始化命令，让 PKI 能在迁移前获得专用导入账号，其他业务服务也能按相同约定从空库准备账号、超时与默认权限。

### 1.2 范围

- 新增 `iotctl pg init --service <服务>`，每次只处理一个明确指定且有自有 PostgreSQL 数据库的服务。覆盖现有的四类账号、可选的集群监控账号授权和仅 pki 的导入账号。同步修正本地 PostgreSQL 初始化脚本的函数默认授权，文档和真实 PostgreSQL 测试一起交付。
- 不代替业务迁移，不轮换已有口令，不修改业务数据。现有账号的口令不写入命令行。集群与 PgBouncer、全栈发布各自独立管理。

### 1.3 方案要点

从专用连接配置和 Secret 文件取得凭据，入口只接受固定服务清单，所有对象名由白名单派生。通过 PostgreSQL 会话锁串行初始化，先核对已有账号及库所有权。按需建角色、配置超时，独立建库后事务设置数据库、schema 及默认权限。复跑不重设已有口令。敏感 SQL 不写日志，失败不回显链接或口令。 现有脚本对函数执行权限只做了按 schema 的撤销，按 [PostgreSQL 17 的默认权限规则](https://www.postgresql.org/docs/17/sql-alterdefaultprivileges.html) 还要撤销全局默认 EXECUTE。用独立低权限角色验证。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | apps/iotctl |
| API / proto | 无服务契约变化，仅新增运维命令 |
| 数据库 / 迁移 | 新库和必要角色按 PG-03 准备，导入角色无默认业务表授权，不改旧迁移 |
| 事件契约 | 无 |
| 配置 / 部署 | 增加 iotctl 的 PostgreSQL 专用秘密文件输入。Compose 接线归 PKI 发布 |

### 1.5 风险与回滚

建库不能和角色与授权放在同一个事务。异常时保留已创建对象，检查实际权限和账号归属后修复重跑，禁止自动删库、删角色或重置密码。

### 1.6 验证方式

单测校验输入、服务清单与敏感信息。通过 testcontainers 连接 PostgreSQL 17，验证新库、存量库、重复执行、非预期所有者、跨库隔离、默认权限和 PKI 导入角色。执行模块集成、独立构建与 `make ci`。 在受控测试库里验证一个无业务权限的角色无法执行迁移账号创建的函数。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0080-iotctl-pg-init.md` | 本记录 |
| 新增 | `apps/iotctl/internal/pginit/{config,config_test,init}.go` | 分库初始化、连接限制、事务、权限及配置单测 |
| 新增 | `apps/iotctl/internal/cli/{pg,pg_test,pg_integration_test}.go` | 命令与真实 PostgreSQL 回归 |
| 修改 | `apps/iotctl/{go.mod,internal/cli/root.go,internal/config/config.go}` | 注册命令、凭据配置、依赖声明 |
| 修改 | `deploy/postgres/initdb/10-iot-databases.sh` | 收回新函数的 PUBLIC EXECUTE，以环境变量替代命令行传递角色口令 |
| 修改 | `docs/ops/{iotctl,local-environment}.md`、`docs/standards/database-postgresql.md` | 初始化示例、权限和恢复步骤 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

新库授权前限制连接，已有暂停连接的库拒绝自动开放。无新第三方模块。将已有的 [GORM](https://github.com/go-gorm/gorm/blob/v1.31.2/LICENSE)（MIT，数据库事务）、[pgx](https://github.com/jackc/pgx/blob/v5.12.0/LICENSE)（MIT，集成验证实际登录权限）和 [x/sync](https://go.googlesource.com/sync/+/refs/tags/v0.25.0/LICENSE)（BSD-3-Clause，并发引导测试）改为直接依赖。

### 2.3 验证结果

| 命令或检查 | 结果 |
|---|---|
| `make tidy`、`cd apps/iotctl && GOWORK=off go build ./...`、`golangci-lint run ./...` | 通过，lint 零问题 |
| `cd apps/iotctl && go test -race -shuffle=on -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile=../../.cache/cover-integration/apps_iotctl.out ./...` | 通过。5 种账号、并发引导、原口令与存量行保留、无权限函数调用失败、角色创建回滚、暂停连接与异常归属拒绝均符合预期 |
| `bash -n deploy/postgres/initdb/10-iot-databases.sh`、隔离 `docker run --network none postgres:17.11` 挂载初始化目录、`docker exec` 重跑脚本与 `psql` 检查 | 两轮均有 14 个业务库，迁移创建的新函数仅 app、platform 获授权，ro 无 EXECUTE。测试容器已清理 |
| `make cover-diff` | 91.32%（263/288） |
| 独立 `go build ./cmd/iotctl`，连接脚本准备的空集群，运行 `iotctl pg init --service pki`、`pki migrate up` 与 `pki import-ca --dir …` | 错误管理口令未回显且未创建导入账号，正确口令连续两轮均成功；3 条迁移与两轮密封包导入通过 |
| 隔离库中将 `log_statement` 设为 `all`，重放上述初始化并检查 PostgreSQL 日志 | 记录了创建角色的语句，未检出管理员口令、错误测试口令或导入账号口令 |
| `cd apps/iotctl && govulncheck ./...`、`GOROOT="$(go env GOROOT)" CGO_ENABLED=0 go-licenses report ./cmd/iotctl --ignore github.com/linxin2429/Starling` | 未报告漏洞。许可证清单排序后与 0079 相同，buf 生成模块的源码链接仍需按本地 LICENSE 核实 |
| `make ci` | 通过。全仓 lint、251 份 Markdown、305 张 Mermaid 图、竞态单测、脚本测试、覆盖率门禁及密钥扫描均通过。 |

### 2.4 遗留问题与后续事项

PKI 的一次性引导作业随全栈部署接入。现存函数权限仍应按所属服务复核，初始化命令不批量改写既有对象。
