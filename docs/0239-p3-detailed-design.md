# 0239 P3 规则、告警、通知与配套能力详细设计

| 项目 | 内容 |
|---|---|
| 编号 | 0239 |
| 日期 | 2026-12-27 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [总体设计](architecture/platform-design.md) §5.9、§6、§10，[P2 共享契约](design/data-plane.md)，[ADR-0016](adr/0016-unified-rule-engine-runtime.md)，[0238 RuleGo 调研](0238-rulego-research.md)，[P3 设计](design/p3.md)，[ADR-0049](adr/0049-p3-rule-execution.md)～[ADR-0053](adr/0053-p3-ingest-evidence.md) |

## 一、计划

### 1.1 背景与目标

把 P3 的产品能力与 P2 已约定的后续事项落实到可实施、可联调、可验收的设计。对照当前主线与本地 P2 实现，统一服务边界、数据归属、失败语义、容量假设和实施顺序。设计直接给出选择及理由，区分设计决定、评审状态和将来实施的实测结果。

### 1.2 范围

- 覆盖 rule-eval、rule-sink、托管订阅、alarm、notify、统一规则运行时及数据分析、导出、降采样、调度、推送等配套改动，给出契约、运行与交付验收设计。
- 补充涉及架构或跨服务契约的 ADR、文档入口和实施交接，区分 P3 和后续阶段。只修改文档，不合并 P2 分支，不实施或部署服务，不修改正式 proto、生成文件、数据库或基础设施。

### 1.3 方案要点

- 由多名子代理按文件分工，共用一个阶段设计与改动记录。先对齐已有 ADR、规范与 P2 接口，再汇总跨服务定义，复核相互引用、状态机、权限、幂等和故障窗口。
- 以总体设计 §10 的四项 P3 验收、P2 移交清单与 0238 的十项提案检查覆盖度。以实际依赖及官方资料核对易误用的语义。所有图用 Mermaid。
- 主线 ADR 到 0046，本地 `feat/p2` 已使用 0047、0048。避开在途编号，不改既有已接受 ADR。

### 1.4 影响面

| 维度 | 设计影响 | 本次运行时影响 |
|---|---|---|
| 服务 | rule、alarm、notify 及 P1 / P2 配套服务 | 无 |
| API / proto | 北向资源、内部接口、校验、主体和兼容策略 | 无 |
| 数据库 / 迁移 | PG、Valkey、TDengine、对象存储归属与演进 | 无 |
| 事件契约 | 流、消费者、载荷、标识、确认点与重放 | 无 |
| 配置 / 部署 | 进程边界、最小权限、网络、容量与可观测要求 | 无 |

### 1.5 风险与回滚

并行编写可能在版本、字段、投递保证和容量上产生分歧。以共享契约作索引，按关键链路逐跳交叉复核，核对 P2 实现与主线差异。撤回时以新改动记录撤销设计和索引，保留历史，不回滚线上数据。

### 1.6 验证方式

检查 P3 范围和依赖覆盖，复核接口、消息、权限、时序、容量推导与反例。检查链接与 Mermaid，运行 `git diff --cached --check`、`scripts/check-change-record.sh --staged`、`make docs-lint`、`make ci` 和提交信息校验。实际实现的压测、故障注入与真实送达单列为实施验收。

## 二、实际改动

### 2.1 变更文件

**新增 19 份**

| 路径 | 内容 |
|---|---|
| `docs/0239-p3-detailed-design.md` | 本次计划、交付清单、偏差、验证及待实施事项 |
| `docs/design/p3.md`、`docs/design/p3-contracts.md` | 总入口、冷柜场景、十项调研提案、责任、实施依赖、兼容字段、跨服务方法、流、授权和补偿 |
| `docs/design/rule.md`、`docs/design/rule-runtime.md`、`docs/design/rule-sink.md` | 版本、范围、编译、候选索引、窗口、执行事务、试跑、动作、外部目标、M2M 与托管订阅 |
| `docs/design/alarm.md`、`docs/design/notify.md` | 告警策略、信号、实例、值班、抑制和风暴，通知路由、验证、投递、回证和站内信 |
| `docs/design/p3-integration.md`、`docs/design/p3-ingest.md` | 既有接口接入、逐点资格、授权代次、原始输出冻结、连续处理、切换与回收 |
| `docs/design/p3-scheduler.md`、`docs/design/p3-data.md` | 定时与日历、固定窗口、状态分析、插值、更正、归档、导出与降采样 |
| `docs/design/p3-operations.md`、`docs/design/p3-acceptance.md` | 工作负载、容量、故障处置、回退、负载模型、四项验收、证据和实施拆分 |
| `docs/adr/0049-p3-rule-execution.md`、`docs/adr/0050-p3-signals-and-delivery.md` | 选版与动作提交，信号顺序与逐目标交付 |
| `docs/adr/0051-p3-scheduling-and-analytics.md`、`docs/adr/0052-p3-access-and-isolation.md`、`docs/adr/0053-p3-ingest-evidence.md` | 按原计划点计算，持续授权、规则任务可见性与隔离，上行不变性与完整性 |

**修改 23 份**

| 路径 | 内容 |
|---|---|
| `README.md`、`docs/adr/README.md`、`docs/architecture/platform-design.md` | 索引、提议状态、运行单元、服务边界、总线、存储、阶段范围与验收 |
| `docs/design/data-plane.md`、`docs/design/processor.md`、`docs/design/data.md`、`docs/design/jetstream.md` | 标明 P2 基线与 P3 确认点、进度、流和预算增量 |
| `docs/design/iam.md`、`docs/design/apigw.md`、`docs/design/device.md`、`docs/design/product.md`、`docs/design/command.md` | 授权、接入、范围与模型、影子阶段选择、指令退出和补记 |
| `docs/design/connector.md`、`docs/design/pki.md`、`docs/design/push.md`、`docs/design/script.md`、`docs/design/scheduler.md` | 安全采样、推送可见性、脚本隔离、持续等待和周期任务交接 |
| `docs/standards/api-design.md`、`docs/standards/layering.md`、`docs/standards/security.md` | 规则任务权限、内部方法、分层依赖、机密响应、出站身份与复核 |
| `docs/standards/database-postgresql.md`、`docs/standards/database-tdengine.md`、`docs/standards/messaging-nats.md` | 按组和 writer 登录隔离、表和清单、镜像主键与进度、流、消息、确认与重放规范 |

**删除** 无。

### 2.2 与计划的偏差

- 首轮按四项决策整理。复核 P2 发现部分发布后重投可能改变脚本输出和逐点资格。实测又发现确认位置不能证明处理成功。因此增加 [ADR-0053](adr/0053-p3-ingest-evidence.md) 和[上行专题](design/p3-ingest.md)，把规范化结果和关闭边界分流，增加处理凭证和聚合截点，并重新核算开销。
- 以主线 `58fc39f` 和 P2 `72160c3` 核对代码和未交付项，另复查 P2 后续 `5b1d490` 的模拟器计时增量。未合并另一分支，未改服务、协议、脚本、部署或现有已接受 ADR，未引入运行或构建依赖。所有新增 ADR 均为提议。
- 并行分工后对跨服务接口、权限、补偿、状态与验收做多轮交叉复核，全部归本记录。选择了仅发起人可见的规则发布和更正任务，正式上线须完成该项对 ADR-0036 的局部变更评审。

### 2.3 验证结果

- `make next-change-id`、`git ls-tree -r --name-only feat/p2 docs`、`git diff --name-only 58fc39f 5b1d490 -- api/proto/` 与 `git diff --name-only 72160c3..feat/p2`。主线可用号为 0239。两份 proto 基线只差 `event/v1/trace.proto`。后续 P2 增量不改服务接口。
- 隔离实验目录 `D=$PWD/tmp/p3-design-0239`。在 `pkg` 运行 `go test -race -mod=readonly -count=3 -timeout=4m -v "$D/probe/stream_test.go"`，初次搭集群时修正本地节点路由配置，复测 R1 与 R3 三轮通过。复现 subject 重叠拒绝、同流跨目标去重、两个 10077 及先建 Interest 的必要性，详见[共享契约 §11](design/p3-contracts.md)。
- 在 P2 的 pkg 依赖版本下经临时包装器 `zsh "$probe/run.zsh" run -mod=readonly -p 5 "$probe/<file>.go"` 分别运行 `churn2`、`guard2`、`duplicate`、`split`。本机 R1/R3 复现覆盖拒绝、逼近容量上限、条件争用、切主与迟到重建。不可用共享流或重复确认代替独立控制记录。版本、输入和观察见[上行设计 §8](design/p3-ingest.md)。
- 子任务使用受控的 expr、Valkey、日历、交付和数据归并原型复核边界。覆盖只读脚本、同刻冲突、冷回填、通知与订阅撤权、跨库归并及同毫秒 200001 行。`python3 "$D/verify/order.py"` 枚举 3150 种清理次序和 40320 条处理凭证轨迹，正确协议无误用或提前放行。实验不代替服务验收。
- `node "$D/verify/check.mjs"` 检查 Markdown 表格、相对链接、锚点、章节、JSON 和命令示例。`python3 "$D/verify/cross.py"` 比对 18 项消费者、四条长任务路由、16 类流三档预算、五份 ADR、关键字段与十项调研建议。`python3 "$D/verify/urls.py"` 对新增引用按去片段后的 URL 去重，84 个页面中 83 个直接访问成功。RabbitMQ 确认文档对 curl 返回 403，已另从[官方页面](https://www.rabbitmq.com/docs/confirms)核实。临时工具、探针和日志不纳入仓库。
- `python3 "$D/verify/examples.py"` 核对 4 个 JSON 对象、通知模板 YAML、5 份 ADR 的 YAML 头及 Go 接口示例语法。用 `docker run --rm -i --network none` 启动 `valkey/valkey:8.1.11`，直接执行从文档提取的 Lua CAS 示例。11 个用例及 TTL、异常时原值不变检查通过，含超过浮点精确范围的修订、旧写、同版冲突及非法值。
- 首轮 `make docs-lint`、`make ci` 通过。Markdown 362 份、Mermaid 524 张，新增文档含 97 张图。格式和静态检查、架构、脚本、密钥扫描、带竞态检测的单测和覆盖率门禁通过。仅修改文档，没有可统计的变更语句。`git diff --cached --check`、`scripts/check-change-record.sh --staged` 和 `scripts/check-commit-msg.sh` 检查本次暂存与提交信息。
- 定稿复跑时本机同时有大规模连接负载。回环临时端口范围为 43255～47350，多个测试报告 `listen tcp 127.0.0.1:0: bind: address already in use` 或内嵌 NATS 无法就绪。单独 `go test -race -shuffle=on -count=3 -timeout=45s ./app` 也复现卡住，采集该轮 pkg/app 测试栈后停止该测试进程。临时 `-exec` 包装器为各测试进程单独执行 `unshare --user --map-current-user --net --keep-caps`，只启用各自的回环接口并在 exec 前移除能力。独立网络下该包三轮通过。以 `GOFLAGS="-exec=$D/verify/network" make ci` 核验最终暂存树，保留全部测试、race、随机顺序与覆盖率检查。未改变宿主端口、其他压测或仓库测试脚本。

### 2.4 遗留问题与后续事项

1. 先评审 ADR-0049～0053 与共享契约，再按[实施顺序](design/p3.md)推进。五份提议尚未正式接受。P3 只完成设计，运行指标与资源量为目标或估算，未完成服务实现、环境切换、生产负载、故障演练、真实渠道收件或安全放行。
2. P2 分支运行中的诊断记录只用于风险分析。最终合入时重跑协议、基线负载、故障恢复和新旧权限兼容。P3 必须复核计划头争用、最热分区、消息批率、PG/WAL、磁盘与镜像保留成本。退回旧写者时关闭新资格，不得无证恢复。
3. 并行分支存在历史编号冲突。主线 `58fc39f` 已有 `0238-rulego-research.md`，随后 P2 `5b1d490` 新增 `0238-hold-script-load-by-clock.md`。当前分支编号唯一。整合两线前须按仓库流程协调这两条记录及其引用。本次保留双方既有历史，不修改 P2 工作区。
