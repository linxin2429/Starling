# 0374 默认启用遥测日志

| 项目 | 内容 |
|---|---|
| 编号 | 0374 |
| 日期 | 2027-01-01 |
| 阶段 | P3 |
| 状态 | 已完成 |
| 关联 | [0370](0370-telemetry-s0.md)、[ADR-0081](adr/0081-telemetry-default.md) |

## 一、计划

### 1.1 背景与目标

仓库所有者决定用单块 NVMe 上 NATS 三副本的直接读写性能判定 S0。达标后部署默认启用遥测日志，processor 的吞吐与追赶问题单列跟踪。

### 1.2 范围

- 调整 Compose、Helm 的默认部署配置。复用现有管理身份完成登记、就绪核验和首次全分区启用。保留显式关闭与分区选择。
- 不改处理器、读者或消息契约。不向现有环境执行切换，不扩大账号权限。

### 1.3 方案要点

使用现有的 KV 开关版本区分未配置和人为关闭。首次登记后等待所有分区和三个读者就绪，用期望版本 0 打开，避免并发操作或重启覆盖人工选择。自动和人工打开共用登记与就绪条件，使用现有 Window、Roster 模型验证先登记后写入。Helm 的 iotctl 管理身份由部署方独立持有。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 已支持的常规上报按分区写入原始日志 |
| API、事件、迁移 | 保持现有契约 |
| 配置、部署 | 部署默认建流，读者就绪后才切换。保留升级时的显式选择 |

### 1.5 风险与回滚

未就绪时禁止打开。已登记后通过 `iotctl nats telemetry close --all --execute` 回退到 UPLINK，保留部署配置和读者处理存量。

### 1.6 验证方式

执行遥测模型、管理命令与部署测试。使用隔离的本地全栈核对默认分区、实际流量及关闭后的重启，再按仓库流程做独立审查、集成、部署、smoke 与 CI。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `apps/iotctl/internal/cli`、`apps/iotctl/internal/natsinit` | 新增首次引导命令及测试 |
| 修改 | `deploy/compose`、`deploy/helm/starling`、`test/helm` | 标准部署默认启用，验证实际服务配置、引导依赖与显式关闭 |
| 新增及修改 | [ADR-0081](adr/0081-telemetry-default.md)、`docs/adr/README.md`、`docs/design`、`docs/standards`、`docs/ops`、`CHANGELOG.md` | 记录 S0 的验收范围和首次引导、停用及升级顺序 |

### 2.2 与计划的偏差

Compose 的一次性作业复用 iotctl 镜像与凭据，等到 processor、data-api、data-writer 和 rule-eval 健康后启动，connector 等作业成功才接受连接。Helm 仍由外部运维任务建流和执行引导，业务 Pod 不持有管理身份。独立二进制未提供来源代和依赖时仍按原方式加载，不在服务内部推断是否可启用。

已执行过开关操作的环境保留现有分区选择。仅登记过读者且没有开关版本的环境，执行引导将首次打开全部分区。如需保留关闭状态，先显式执行关闭命令。

### 2.3 验证结果

- `make tla SPEC=telemetry-log` 的 6 个模型通过，38 个反例配置均得到预期结果。沿用 Window 的先登记后打开、Roster 的位置登记保护与已有的 KV 版本条件，没有改变消息协议或模型。
- `make test-focus PACKAGES='apps/iotctl/internal/natsinit apps/iotctl/internal/cli'` 通过，覆盖就绪前不打开、取消、并发关闭、部分开启后重启及禁用部署。
- `make lint-focus` 通过。独立审查复核了首次引导的并发写入条件、Compose 依赖和 S0 数据。按审查意见补充了分步启用、P3 发布顺序和 P2 基线的指标范围。
- 无分片 `make test-integration` 的 23 个模块通过。`scripts/verify-observability-rules.sh --grafana` 核对 372 条告警手册并成功加载 20 个看板。
- 首次 `make lint-helm` 在 `TestWorkloads` 的 processor、data-writer、rule-eval 三项失败。默认启用增加了按读者落后帧数扩缩的 Prometheus 触发器。两个开关值现在都逐项检查所有 JetStream 消费者，并在启用时额外核对四个读者的查询、地址与阈值。修正测试格式后完整复测通过。
- 隔离项目 `starling-s0-0370` 未设置 `IOT_TELEMETRY_LOG_ENABLED`，`make up` 后 KV 和两个 connector 均为 8 个分区。`make seed`、`make load SCENARIO=smoke` 通过，6 台设备在线，351 条属性、35 条事件和 60 条指令日志与预期完全一致。原始日志与标准化日志的分区 2、3、6 均有写入。
- 关闭全部分区及仅打开 0、3 后分别重新执行 Compose 引导作业，KV 和两个 connector 均保留相应设置。最终关闭并通过 `status --require-drained`，撤销 smoke 创建的应用和角色，停用隔离项目并保留数据卷。Helm 验证覆盖模板、服务配置加载和扩缩容配置，未连接 Kubernetes 集群。
- Helm 测试修改使首次集成结果的源码摘要失效，首次 `make ci` 仅按单测通过。最终版本重跑无分片 `make test-integration` 和完整 `make ci`，均通过，合并 23 份已核验的集成覆盖率，变更行覆盖率 80.33%（49/61）。

### 2.4 遗留问题与后续事项

见 [未解决的问题](open-issues.md)。
