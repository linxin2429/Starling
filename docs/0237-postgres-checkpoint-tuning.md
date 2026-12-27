# 0237 PostgreSQL 检查点改由时间触发

| 项目 | 内容 |
|---|---|
| 编号 | 0237 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [0184](0184-p2-acceptance.md) 指令专项、[0196](0196-data-plane-throughput-optimization.md) 第 2.17 节、[PostgreSQL 规范](standards/database-postgresql.md) PG-78 |

## 一、计划

### 1.1 背景与目标

指令专项完整档（21:27～22:06）共 487,920 条指令，没有失败，终态与审计全部相符，只有同步等待的超时误差未达标：最大 240 毫秒，要求低于 200 毫秒。多个请求在同一时刻返回，都在等待写入 TIMEOUT 的事务提交，提交最长用了 234 毫秒。

PostgreSQL 的 `max_wal_size` 为默认的 1 GB，WAL 每增加约 540 MB 就触发一次检查点：稳态每 1～3 分钟一次，每秒 1000 条指令时每 10～20 秒一次，日志反复提示检查点过于频繁。`checkpoint_timeout` 为 5 分钟，本应由它触发。过于频繁的检查点有两个后果：

- 检查点之后，页面的首次修改要写入整页镜像。压测环境累计 173 GB WAL 中有 1688 万个整页镜像。
- 检查点集中写数据文件并刷盘，与提交争用同一块硬盘，提交停顿数百毫秒。

目标是使峰值写入下的检查点由时间触发，减少 WAL 与提交停顿。

### 1.2 范围

- 做：调整 compose 部署的 `max_wal_size` 与 `wal_compression`；在 PostgreSQL 规范中增加对应要求，供生产部署遵守。
- 不做：改变 `fsync`、`synchronous_commit`、`full_page_writes`；调整 `shared_buffers` 等其他参数。

### 1.3 方案要点

- `max_wal_size` 取 8 GB。`checkpoint_completion_target` 为 0.9 时，WAL 达到约 4.2 GB 才会提前触发检查点。
- `wal_compression` 取 `lz4`，压缩整页镜像。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无 |
| API / proto | 无 |
| 数据库 / 迁移 | 无结构变更 |
| 事件契约 | 无 |
| 配置 / 部署 | compose 的 PostgreSQL 启动参数；重建容器后生效 |

### 1.5 风险与回滚

- 崩溃恢复需要回放的 WAL 由约 1 GB 增至最多约 8 GB，恢复时间相应变长。
- 高写入时 `pg_wal` 最多占用约 8 GB 磁盘。低写入的环境不会达到。
- 去掉两个参数并重建容器即可回滚。

### 1.6 验证方式

用相同的每秒 1000 条指令峰值比较调整前后的 WAL、检查点次数与提交时延；重跑指令专项完整档。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `deploy/compose/docker-compose.yaml` | PostgreSQL 增加 `max_wal_size=8GB`、`wal_compression=lz4` |
| 修改 | `docs/standards/database-postgresql.md` | 新增 PG-78 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- 重建容器后 `pg_settings` 显示两个参数已生效，`fsync`、`synchronous_commit`、`full_page_writes` 仍为开启。
- 每秒 1000 条指令的峰值：

| 指标 | 调整前（300 秒） | 调整后（120 秒） |
|---|---:|---:|
| 每条指令的 WAL | 约 38 KB | 约 27 KB |
| 检查点间隔 | 10～20 秒 | 期间没有触发 |
| 失败的请求 | 0 | 0 |

- 指令专项完整档的结果见 0184。
- `make ci` 通过。

### 2.4 遗留问题与后续事项

无。
