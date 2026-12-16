# P1 计数列滚动升级手册

本次发布为扩展阶段（版本 N）。服务仍读原列，排序、配额、约束和 API 取值范围均沿用原定义。新程序在同一条 SQL 中同步写入相应的 `bigint` 列。**部署新程序前必须先完成对应库的迁移。** 已经迁移的库可以运行 N−1 程序。

## 范围

每个原列名追加 `_v2` 后即为新列名。三份迁移新增 15 个可空列，均无默认值。已有取值范围的列新增 10 个 `NOT VALID` 检查约束，约束对写入立即生效，历史行校验待回填后执行。设备租户的 5 项用量共用 1 个约束。

| 数据库和迁移 | 表 | 原列 |
|---|---|---|
| [iot_iam](../../services/iam/internal/data/migrations/20261216182500_expand_iam_counts.sql) | `department` | `sort_order` |
| iot_iam | `iam_user` | `failed_login_count` |
| [iot_product](../../services/product/internal/data/migrations/20261216182603_expand_product_counts.sql) | `product_category` | `sort_order` |
| iot_product | `product_tsl_version`、`product_tsl_ledger` | 两表各有 `row_bytes`、`column_count` |
| iot_product | `product_tenant_usage` | `product_count` |
| [iot_device](../../services/device/internal/data/migrations/20261216182500_expand_device_counts.sql) | `device_group` | `member_count` |
| iot_device | `device_import_row` | `row_number` |
| iot_device | `device_tenant_usage` | `device_count`、`group_count`、`active_task_count`、`upload_count`、`export_count` |

**空值与差异。** 旧实例插入时会留下空值，更新原列时可能让非空的新列过期。两种情况都要核对。全新库的 10 条预置品类来自较早的迁移，同样需要后续回填。已发布的物模型历史版本只追加，正常业务不会再次写入。导入暂存行会在任务结束后删除，验收行号应在导入期间进行。

## 升级与回退

1. 确认各服务的迁移和应用身份分离，记下可回退的镜像版本。迁移期间保留旧应用。检查迁移连接的 `lock_timeout` 为 5 秒。超时则查阻塞事务，改在低峰重试。
2. 按[部署手册](../../deploy/helm/starling/README.md)在各服务数据库分别运行新版 `migrate up`。核对 goose 版本、列注释与约束。重复执行应没有待应用的迁移。
3. 用旧应用核对登录和部门、模型发布、设备分组与导入。再滚动替换服务及使用相同数据层的作业。按批次观察错误率、配额拒绝、登录失败与导入进度。复测时单独记录新版创建的测试样本，核对其新旧列一致。
4. 升级出错时停止后续批次，回退应用至兼容的 N−1 镜像，保留扩展列。不得回退生产数据库、改写历史 SQL 或清卷。回退期间可能再次出现差异，须重新核对后才能切读。

### 隔离环境复现

使用独立的 Compose 项目、镜像标签、端口和卷。下面假定 `COMPOSE_ENV` 指向已准备好的独立开发配置，项目名与当前运行的旧栈一致。不得在共享环境运行验收数据写入。按[全栈验收手册](p1-e2e.md)先在旧版本建立基线，再在新版本仓库执行以下操作。

```bash
set -euo pipefail
: "${COMPOSE_ENV:?请指定隔离环境文件}"
project=$(docker compose --project-directory deploy/compose -f deploy/compose/docker-compose.yaml \
  --env-file "$COMPOSE_ENV" --profile '*' config --format json | jq -er '.name')
test "$project" = starling-p1-check
dc=(docker compose --project-directory deploy/compose -f deploy/compose/docker-compose.yaml
    --env-file "$COMPOSE_ENV" --profile '*')
before=$("${dc[@]}" ps -q iam product device | sort)
test "$(printf '%s\n' "$before" | grep -c .)" = 3
make docker IMAGE_TAG="$project" INCLUDE_DEMO=1 PUSH=0
for service in iam product device; do
  "${dc[@]}" run --rm --no-deps --pull never "$service-migrate"
done
test "$before" = "$("${dc[@]}" ps -q iam product device | sort)"
```

此处只替换镜像标签并运行一次性迁移，三个常驻容器的 ID 应与迁移前相同。此时运行旧应用的全量 e2e。再执行 `make up COMPOSE_ENV="$COMPOSE_ENV" UP_TIMEOUT=600` 升级应用，按手册重跑种子、冒烟、观测与 e2e。所有 `make` 验收命令均需显式指定对应的 `COMPOSE_ENV`。本次演练结果见 [0097](../0097-p1-schema-compatibility-acceptance.md)。

## 差异核对

在受授权的服务内使用 [pkg/db](../../pkg/db/tx.go) 的 `InTx` 和 `db.ReadOnly()`，从认证主体取得租户并绑定查询参数。示例为单租户的登录失败计数，`?` 由 GORM 绑定为事务对应的租户 UUID。先在小范围核对，较大的表按主键窗口限制工作量。只输出汇总值。

```sql
SELECT count(*) AS total_rows,
       count(*) FILTER (WHERE failed_login_count_v2 IS NULL) AS missing_rows,
       count(*) FILTER (
           WHERE failed_login_count_v2 IS NOT NULL
             AND failed_login_count_v2 IS DISTINCT FROM failed_login_count
       ) AS stale_rows
FROM iam_user
WHERE tenant_id = ?;
```

其他租户表逐列沿用相同的空值与差异条件，保留租户过滤。平台级 `product_category` 由授权的平台操作单独核对。缺失或过期数非零时不能切读。零样本不能作为验证成功的证据。

## 后续发布条件

- **回填前**确认 N−1 实例和作业均已退出。依照 [PG-51～PG-56](../standards/database-postgresql.md#8-迁移)评审各服务的平台任务与最小权限。现有迁移不包含租户 DML，也未给应用或平台角色新增授权。不得借用迁移账号、临时关闭 RLS 或放宽历史版本的业务写权限。
- **回填与校验**由后续获准的 `<svc>_platform` 任务分批处理，每批最多 5000 行。记录主体、范围、进度、结果，支持幂等重试和断点续跑。以行内当前原值修正空值和差异，避免用早先读取的快照覆盖并发更新。回填后重新核对，分步验证检查约束及非空条件。
- **准备切读**需先处理依赖原列的索引和约束，包括品类父节点与排序的未删除行索引、导入行号的租户任务唯一索引及状态查询索引。按 PG-55 单独执行并发索引迁移，核验有效性与查询计划。
- **N+1** 在全量一致且回退路径验证后切读新列，继续双写。**N+2** 在旧版读路径退出并处理原列的非空、默认值和索引依赖后停止写旧列。后续版本满足兼容窗口且代码与 GORM 模型不再引用时，才可单独前滚删除旧列。
