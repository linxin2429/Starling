# 迁移与容器构建检查

`make lint`、`make ci` 和 GitHub Actions 的 `lint` 任务都执行以下两项检查。单独排查时可在仓库根目录运行相应目标。

| 命令 | 输入 | 失败条件 |
|---|---|---|
| `make lint-sql` | `services/*/internal/data/migrations/*.sql` 的 goose Up | 新发现、历史发现范围或文件摘要变化、敏感字段的列不合规、工具异常、没有迁移 |
| `make lint-docker` | Git 已跟踪和未忽略的新 `Dockerfile`、`Dockerfile.*`、`*.Dockerfile`，排除 `*.dockerignore` | 任意 style 及以上发现、缺少共享 Dockerfile、工具异常 |

## 工具来源与升级

`make tools` 通过[安装脚本](../../scripts/install-deploy-lint.sh)下载 [Squawk v2.75.0](https://github.com/sbdchd/squawk/releases/tag/v2.75.0) 和 [Hadolint v2.16.1](https://github.com/hadolint/hadolint/releases/tag/v2.16.1)。脚本覆盖 Linux 和 macOS 的 x86-64 与 arm64，每次使用前按内置 SHA-256 验证缓存。已缓存正确二进制时两项扫描都在本地完成。扫描无需数据库、Docker 守护进程或云端服务。

升级时从上游带版本的 Release 核对各平台资产名称、`digest`、许可证和变更日志，同步更新脚本与改动记录。运行 `make lint-sql lint-docker test-scripts`，逐项检查规则和定位差异。校验和不符时不要执行文件，先查证下载来源与版本。

## PostgreSQL 迁移

[检查器](../../tools/cmd/migrationlint/main.go)采用 PostgreSQL 17 规则。PG-50 要求线上只前滚，因此生产检查只向 Squawk 传入 Up。默认由 goose 包裹事务，声明 `-- +goose NO TRANSACTION` 时关闭该假设。Go 迁移、回退段和实际数据库行为仍由代码评审及集成测试验证。

检查器用两条 `SET` 替换内存中的 Up 标记，模拟 `lock_timeout=5s`、`statement_timeout=15min`，保留源文件行号。来源包括[迁移连接](../../pkg/db/migrate.go#L84-L88)、[迁移角色](../../apps/iotctl/internal/pginit/config.go#L49)和[本地初始化](../../deploy/postgres/initdb/10-iot-databases.sh#L68)。[脚本自测](../../scripts/deploy-lint-test.sh)会核对这三处默认值。迁移执行前仍须由部署方按 PG-42 核实环境中的实际值。检查器只读取文件，不连接数据库。

新增脚本按照 [PG-48 至 PG-57](../standards/database-postgresql.md#L286-L295) 处理。优先修正告警。确有需要时，按 [Squawk 的单条语句注释格式](https://squawkhq.com/docs/cli)显式列出规则名，并在迁移中用注释解释理由，交由评审确认。检查器拒绝整文件和未指名规则的豁免，显式使用空的 Squawk 配置以免读入环境中的全局豁免。

### 敏感字段的列

检查器按次序应用同一服务的静态 DDL，对最终的列核对 [SEC-04](../standards/security.md#1-安全红线) 和 [PG-63、PG-64](../standards/database-postgresql.md#10-敏感数据)：

- 名称含 `secret`、`password`、`credential`、`token`、`private_key`、`ca_key` 等词，且类型可能存放凭据的列，须命名为 `*_cipher`，或是 `*_hash`、`*_hmac`、`*_digest`。数值、时间和 UUID 列不受限制。
- `*_cipher` 列须为 `bytea`，同表须有名称以 `key_version` 结尾的列。
- 列必须能从语句中确定。`CREATE TABLE AS`、`LIKE`、带标签的美元引用和不成对的引号会直接报错，不会跳过。

名称命中而内容不是凭据的列，按「服务.表.列」在[检查器](../../tools/cmd/migrationlint/secrets.go)的 `notSecret` 中登记并写明内容。以下情况检查不到，由评审确认：

- 列名看不出的敏感内容，以及 JSON 内的字段。
- 写入前是否已加密。
- `DO` 块和函数体中的语句、`SELECT INTO` 建立的表，以及 `pkg/dekstore`、`pkg/lro`、`pkg/mq/outbox` 在代码中内嵌的建表语句。

### 历史发现待评审

在 `435472f` 的 21 份迁移中，11 份包含 24 项 `prefer-bigint-over-int` 和 1 项 `prefer-bigint-over-smallint`。PG-52 禁止重写已合入的迁移。[历史清单](../../tools/cmd/migrationlint/history.go)只记录这批发现，逐一核对完整文件 SHA-256、路径、规则、行和起止列。每次都会输出原始告警与评审依据。重复、缺失、内容或范围变化均阻断。新文件不加入此清单。

[PG-16](../standards/database-postgresql.md#L85) 要求计数与序号使用 `bigint`。其中 15 个字段已增加可空列并开始双写，兼容期继续读取原列。升级、回退与切读条件见[计数列滚动升级手册](p1-counts-upgrade.md)。旧迁移不变，25 条历史发现仍会逐项报告，表中依据供数据模型评审。

| 范围 | 项数 | 当前处理与评审依据 |
|---|---:|---|
| device、product、iam 的密钥版本及 PII 密钥版本 | 4 | [PG-63](../standards/database-postgresql.md#10-敏感数据) 明确采用 `integer`，包括按字段区分的版本 |
| iam 的目录版本、租户 DEK 和 KEK 版本 | 3 | [IAM 租户设置与密钥版本](../design/iam.md#82-postgresql-表清单)保留原列宽度。目录版本超出有符号 32 位范围时[拒绝写入](../0094-iam-expand-counts.md)，DEK 和 KEK 版本与密钥存储类型一并评审 |
| iam 的部门排序、深度和登录失败计数 | 3 | [部门与用户表](../design/iam.md#82-postgresql-表清单) 规定深度为 1 至 10，另 2 项[已扩展](../0094-iam-expand-counts.md) |
| iam 的限流速率与突发额度 | 2 | [应用限流契约](../../api/proto/iot/iam/v1/app_service.proto)为 int32，应用配置上限分别为每秒 10000 次与突发 20000 次 |
| product 的分类排序、物模型版本与台账预算、租户用量 | 6 | [产品表设计](../design/product.md#82-postgresql-表清单) 和[物模型预算上限](../design/product.md#53-物模型规则)，6 项[已扩展](../0095-product-expand-counts.md) |
| device 的分组成员、租户用量和导入行号 | 7 | [设备表设计](../design/device.md#82-postgresql-表清单)，7 项[已扩展](../0096-device-expand-counts.md) |

## Dockerfile

Hadolint 独立运行在开发机和 CI，采用[仓库配置](../../.hadolint.yaml)，清空进程继承的环境并关闭注释豁免。修复构建指令后重跑 `make lint-docker`。共享构建阶段用 `go -C` 选择服务模块目录，仍由 `SVC` 和 `MAIN` 指定入口。工具不进入应用二进制或部署镜像。
