# 0243 合并 P2 核心数据链路与待验证问题

| 项目 | 内容 |
|---|---|
| 编号 | 0243 |
| 日期 | 2026-12-27 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [P2 阶段验收](0184-p2-acceptance.md)、[吞吐优化](0196-data-plane-throughput-optimization.md)、[稳定性演练报告](ops/p2-stability-drill.md)、[数据面验收映射](design/data-plane.md#127-验收映射) |

## 一、计划

### 1.1 背景与目标

P2 的实现与大部分验收已在 `feat/p2` 完成。仓库所有者决定先合并到 `main`，剩余验收随后进行。本记录说明合并内容，并列出合并后仍需验证的问题。

**合并不代表 P2 达到阶段完成定义。** 第 1.3 节的问题全部关闭之前，P2 不能用于生产。

### 1.2 范围

- 做：以 squash 方式合并 `feat/p2`，解决与 `main` 的冲突和编号冲突，登记待验证问题。
- 不做：执行剩余验收；修改 P3 设计。

### 1.3 待验证问题

**A. 已测量但未达标，或发现异常**

| 编号 | 问题 | 现有证据 | 通过条件 |
|---|---|---|---|
| A1 | 查询隔离（[data](design/data.md) G7）未达标 | 另一租户以最大范围聚合时，单设备原始数据查询的 P99 由 106.9 ms 升到 133.2 ms，增长 25%。最新值与聚合增长 8%、12%。该轮压测因模拟器发送迟到而无效 | 重跑数据专项，三类查询的 P99 增长都低于 20%。仍不达标时继续降低大范围聚合对 TDengine 的占用（[0240](0240-aggregate-query-cost.md)） |
| A2 | 数据库长时间停顿时，指令状态消息进入死信 | 12 月 27 日 05:54 PostgreSQL 提交停顿最长 17 秒，`dlq.command.command-status` 出现 2 条。此前停止 Valkey 130 秒时出现 1 条 | 确认 `command-status` 的重投次数与间隔能覆盖数据库主从切换的时长，或说明进入死信后由平台接口重放是预期处理，并写入 command 设计 |
| A3 | 指令日志写入 TDengine 的 P99 约 0.97～1.12 秒 | 每秒 1 万条的多轮观测。基线场景只判定属性事件与最新值的写入时延，没有判定这一项 | 确认 [data](design/data.md) G2 的“低于 1 秒”是否包含 `data-writer-cmdlog`。包含时优化并加入判据，不包含时在设计中写明 |
| A4 | 模拟器超出自身的内存目标（[设备 SDK](design/device-sdk.md) G5，不超过 4 GiB） | 仓库默认的内存上限 3904 MiB、`GOMAXPROCS=4` 在 10 万连接时频繁回收，发送迟到使压测无效。通过的基线使用 `GOGC=800`、16 GiB 上限与 `GOMAXPROCS=6`，常驻内存 15.8 GB。这组参数只在本机的压测副本中，没有进入仓库 | 降低模拟器的内存与回收开销，或由仓库所有者调整 G5。之后用仓库自带的配置跑通 `p2-baseline` |

**B. 尚未执行或需要重跑**

| 编号 | 项目 | 状态 | 通过条件 |
|---|---|---|---|
| B1 | 推送专项 `baseline`、`control`、`slow`、`overload`、`interrupt`、`revoke`、`single`、`adapter`、`connector` | 未得到结论。两台设备曾测得处理 P99 1.3～3.7 秒，当时存储拥塞，存储调整后没有重新测量 | [push](design/push.md) 的 PU-8 各项判据，每秒 1 万条时处理 P99 低于 1 秒 |
| B2 | `p2-tdengine-outage` | 未执行 | 停止读写入口 30 分钟，恢复后 15 分钟内补写完整 |
| B3 | `p2-data-column-sets` | 未执行 | 200 个产品、每个 5 种列组合的稳态与补写完整 |
| B4 | `p2-script-tenant` | 未执行 | 单租户脚本流量停止处理 2 分钟后恢复，全部成功 |
| B5 | `p2-script-medium` | 第 1 轮无效，模拟器调度延迟 P99 128 ms | 重跑通过 |
| B6 | `p2-script-slow` | 第 1 轮无效，工具已由 [0241](0241-hold-script-load-by-clock.md) 修正 | 重跑通过 |

**C. 收尾**

| 编号 | 项目 | 说明 |
|---|---|---|
| C1 | 补全[演练报告](ops/p2-stability-drill.md) | 标为“待执行”的行与 B2、B5、B6 等结果对应 |
| C2 | 回填 [push](design/push.md) 第 12 节的压测实测 | 依赖 B1 |
| C3 | 更新 0184 的步骤状态，P2 达到完成定义后更新 README 与平台设计的阶段状态 | 依赖以上全部 |

**已知的环境限制**

- 三个 NATS 节点在同一台设备上，没有验证主机故障，由 P5 承担。
- 第二台设备的系统盘长时间高负载写入后会停顿数秒，需要在测试间隙执行 TRIM。Mac mini 的内置有线网卡在高负载下引发内核崩溃，不能承担压测。

### 1.4 方案要点

- `main` 在分叉后新增 P3 设计与 RuleGo 调研两个提交，只涉及文档。合并后的代码与 `feat/p2` 相同。
- 按 [Git 规范](standards/git-workflow.md) 第 8 节使用 squash，`main` 上形成一个提交。各项修改的过程见各自的改动记录；`feat/p2` 分支保留，供查阅 0184、0196 引用的提交。
- 两条分支都使用了 0238 与 0239。`main` 上的记录不改号，P2 的两份记录改为 0241、0242。

### 1.5 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 新增 connector-mqtt、processor、script-runner、command、scheduler、data、push；扩展 iam、product、device、pki、apigw |
| API / proto | `iot.event.v1` 的报文追踪改为按批合并的消息（ADR-0047），`buf breaking` 对比 `main` 通过；其余 P2 契约此前已在 `main` |
| 数据库 / 迁移 | 新增服务的库与 P1 服务的增量迁移 |
| 配置 / 部署 | 新增服务的 Compose 与 Helm 配置，升级步骤见[升级手册](ops/p2-upgrade.md) |

### 1.6 风险与回滚

合并后发现严重问题时在 `main` 上 `git revert` 该提交。已经执行的数据库迁移只前滚。

### 1.7 验证方式

在合并后的代码上执行 `make ci BASE=main`、`make test-integration` 与 `make lint-helm`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0243-p2-merge-open-verification.md` | 本记录 |
| 重命名 | `docs/0241-hold-script-load-by-clock.md`、`docs/0242-verify-count-scan-order.md` | 原编号为 0238、0239 |
| 修改 | `README.md` | 说明 P2 的合并状态与待验证问题的位置，合并双方的文档索引 |
| 修改 | `docs/adr/README.md`、`docs/standards/database-postgresql.md`、`docs/standards/messaging-nats.md` | 合并双方对同一段落的补充 |
| 修改 | `docs/0184-p2-acceptance.md`、`docs/0196-data-plane-throughput-optimization.md`、`docs/ops/p2-stability-drill.md` | 更新改号后的引用，待验证问题指向本记录 |
| 修改 | `docs/design/data.md`、`docs/design/device-sdk.md`、`docs/design/push.md` | 在未达标或未回填的指标旁注明本记录的编号 |

P2 其余改动见 0124～0242 中属于 P2 的各份记录。

### 2.2 与计划的偏差

无。

### 2.3 验证结果

在合并后的代码上执行：

- `make test-integration`：217 个包全部通过，没有跳过。
- `make ci BASE=main`：通过，变更行覆盖率 90.69%。
- `make lint-helm`、`make lint-breaking BREAKING_BRANCH=main`：通过。

### 2.4 遗留问题与后续事项

见第 1.3 节。
