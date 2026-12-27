# 0217 接入节点的内存软上限低于常驻内存指标

| 项目 | 内容 |
|---|---|
| 编号 | 0217 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [connector 设计](design/connector.md) 第 2、12 节与附录 C，[P2 阶段验收](0184-p2-acceptance.md) 步骤 9 |

## 一、计划

### 1.1 背景与目标

接入专项 `TestSingleNodeCapacity` 在单节点建立 5 万条连接，常驻内存峰值 3371 MiB，超过设计 G7 的 3 GiB。每连接的增量为 39.7 KiB，与设计估算的 40 KB 一致，超出部分是尚未回收的垃圾：

- 接入节点的 `GOMEMLIMIT` 为 3.5 GiB，压测环境另设 `GOGC=300`。回收目标约为存活堆的 4 倍，实际由 `GOMEMLIMIT` 决定何时回收，常驻内存因此可以升到 3.5 GiB。
- `GOMEMLIMIT` 高于 3 GiB，任何 `GOGC` 下都不能保证达到 G7。
- 内核的套接字缓冲不计入常驻内存，但计入容器内存。上限为 4 GiB 时，3.5 GiB 只给 5 万条连接的套接字留 0.5 GiB。

目标：单节点 5 万连接时，常驻内存由配置保证不超过 3 GiB。

### 1.2 范围

- 做：接入节点的 `GOMEMLIMIT` 改为 2.75 GiB，包括本地 Compose、压测叠加文件与 Helm。
- 不做：修改 `GOGC`、容器内存上限、连接上限与 G7。

### 1.3 方案要点

`GOMEMLIMIT` 包含堆、协程栈与运行时元数据，不含可执行文件的映射（不到 100 MiB）。取 2816 MiB 时，常驻内存约 2.9 GiB，低于 3 GiB；5 万连接的存活内存约 2 GiB，仍有约 0.8 GiB 供两次回收之间分配。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | connector |
| 部署 | Compose 与 Helm 中 connector 的 `GOMEMLIMIT` 由 3584 MiB 改为 2816 MiB |
| API / 数据库 / 事件契约 / 配置 | 无 |

### 1.5 风险与回滚

连接数接近上限时回收更频繁，多用少量 CPU。恢复原值即可回滚。

### 1.6 验证方式

- `test/helm` 渲染测试核对取值；`make ci`、`make lint-helm`。
- 重跑 `TestSingleNodeCapacity`。

## 二、实际改动

### 2.1 变更文件清单

**修改**

- `deploy/compose/docker-compose.yaml`、`docker-compose.load.yaml`、`deploy/helm/starling/values.yaml`：connector 的 `GOMEMLIMIT` 改为 2816 MiB。
- `test/helm/rollout_test.go`：核对新的取值。
- `docs/design/connector.md` 第 12 节与附录 C：更新取值与依据。

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- `make ci` 通过。
- `make lint-helm` 通过。
- `TestSingleNodeCapacity` 与其他修复一起重跑，结果记录在 [P2 阶段验收](0184-p2-acceptance.md) 步骤 9。

### 2.4 遗留问题与后续事项

无。
