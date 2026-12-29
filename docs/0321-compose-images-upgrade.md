# 0321 升级 NATS 与可观测性辅助镜像

| 项目 | 内容 |
|---|---|
| 编号 | 0321 |
| 日期 | 2026-12-29 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | Dependabot #1～#5，[本地全栈环境](ops/local-environment.md)，[第三方许可证清单](security/third-party-licenses.md) |

## 一、计划

### 1.1 背景与目标

Dependabot 分别提出五个 Compose 镜像的升级。#1～#4 的作业失败来自一个月前的 `main` 基线，与升级无关。目标是一次合入五项升级，并使仓库中登记的版本、摘要和测试用镜像保持一致。

### 1.2 范围

- 做：五个镜像的版本、摘要、许可证链接、文档和脚本，测试使用的 NATS 镜像。
- 不做：设计文档中注明版本的历史实测结论、嵌入式 `nats-server` 模块（见 0324）。

### 1.3 方案要点

| 镜像 | 版本 | 核对结论 |
|---|---|---|
| `nats` | 2.15.2 → 2.15.4 | 修复 filestore 截断和压缩后已删除消息重现、WorkQueue 重叠过滤器校验、流反复重建等问题，无需改配置 |
| `axllent/mailpit` | 1.33.1 → 1.34.0 | 修复 SMTP 崩溃漏洞 GHSA-v887-64wg-qqc9。移除的旧参数本仓库未使用 |
| `prometheuscommunity/postgres-exporter` | 0.20.1 → 0.21.1 | `DATA_SOURCE_URI` 已弃用，改用 `--datasource.uri`。账号与口令仍经环境变量传入。看板和告警未使用标签有变化的指标 |
| `oliver006/redis_exporter` | 1.97.0 → 1.99.0 | 只有修复 |
| `telemetrygen` | 0.165.0 → 0.166.0 | 仅用于遥测冒烟 |

许可证均未变化，逐一核对了新版本的 LICENSE。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 本地与 CI 的 Compose 镜像，postgres-exporter 的启动参数 |

### 1.5 风险与回滚

postgres-exporter 0.21 把计数器按 2^53 回绕，超过该值的计数器在升级后第一次抓取时可能出现一次虚假的速率尖峰。撤回本提交即可恢复，NATS 2.15.x 之间的存储格式兼容。

### 1.6 验证方式

在隔离网络中启动新镜像，核对健康检查和看板所用指标。执行完整 `make ci`。合并前由 PR 的 GitHub CI 运行全部集成测试和 `make lint-helm`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `deploy/compose/docker-compose.yaml` | 五个镜像的版本，postgres-exporter 的连接地址改用参数 |
| 修改 | `pkg/testutil/images.go`、`Makefile`、集成测试注释 | 测试用 NATS 镜像及其说明 |
| 修改 | `scripts/verify-observability-alerts.sh` | mailpit 版本 |
| 修改 | `docs/security/container-digests.tsv`、`docs/security/third-party-licenses.md`、`docs/ops/local-environment.md` | 版本、摘要与许可证链接 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- 隔离网络中新镜像的健康检查全部通过。postgres-exporter 按 Compose 的参数连接 PostgreSQL 17.11，看板与告警使用的 `pg_*` 指标均有值，日志没有弃用警告。redis_exporter 返回 `redis_up 1`，NATS 报告版本 2.15.4。
- 完整 `make ci` 通过。
- 本机没有 helm，`make lint-helm` 由 GitHub CI 执行。未启动完整的日常 Compose 环境。

### 2.4 遗留问题与后续事项

无。
