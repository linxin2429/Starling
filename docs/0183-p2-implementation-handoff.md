# 0183 P2 核心数据链路实施交接

| 项目 | 内容 |
|---|---|
| 编号 | 0183 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 交接完成，P2 验收中 |
| 关联 | [阶段目标](architecture/platform-design.md#10-分阶段实施)、[设计交接](0120-p2-design-handoff.md)、[实施计划](0124-p2-implementation-plan.md)、[验收映射](design/data-plane.md#127-验收映射) |

**P2 主体实现已提交，阶段验收尚未完成。** 继续使用本地 `feat/p2`。建议先复测最终代码的双节点场景、压测栈选主和脚本超时，再执行 10 万设备的正式基线。当前证据支持 1 万设备、每秒 1,000 条、持续 30 分钟的三副本全链路核对。生产放行仍受 [ADR-0046](adr/0046-tdengine-reader-write-risk-acceptance.md) 的补偿措施及审查约束。

## 一、计划

### 1.1 背景与目标

按仓库所有者要求先保存 P2 当前实现，交接已取得的证据、问题与复测顺序。明确区分代码提交状态和阶段验收结论，下一轮可直接从本地分支继续。

### 1.2 范围

汇总自 `8f81e07` 起的 P2 本地变更，覆盖服务、设备端、部署、运维、验证与遗留风险。暂停新的长时负载，保留已结束的真实结果。此次不发布、不推送、不更改后续阶段边界。

### 1.3 方案要点

以平台设计第 10 节的五项要求为索引，分别记录端到端结果、组件证据、失败及缺测项。列出最小复测命令、隔离条件、判据和改动记录入口。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务、API、数据库与事件 | 本记录只汇总证据 |
| 配置与部署 | 记录验证环境边界、启停顺序和生产前提 |

### 1.5 风险与回滚

禁止用缩量数据、单组件结果或已完成的提交替代全量验收。只在独立项目上做进程终止、停机和清理。应用回退与数据库前滚见 [P2 升级说明](ops/p2-upgrade.md)。

### 1.6 验证方式

核对本地提交、变更清单、测试日志、模拟器输出、核对报告和文档相对链接。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0183-p2-implementation-handoff.md` | 本记录与接续步骤 |
| 修改 | 无 | 无 |
| 删除 | 无 | 无 |

### 2.2 与计划的偏差

按本次交接范围，保留已跑完的压测结果，未追加整轮长压测。按仓库所有者的收尾要求，末批提交共用完整交付快照的 `make ci` 结果，逐项保留独立记录、暂存检查和本地提交。各任务记录中的完成状态指对应交付项。总体设计的五项指标按下表分别判定。

### 2.3 验证结果

本地分支为 `feat/p2`，基线为 `8f81e07`，未推送远端。已核对 0124–0183 编号连续、每项一份改动记录。合并后的代码检出连续两次执行 `make tidy` 未产生差异。验证使用的两个独立 Compose 项目已停止并清理，二者的容器和卷数量均为 0，28 个专用镜像标签已移除。后续复测需新建隔离环境。

#### 最终提交与检查

本轮包含 60 个本地提交，交接前最后一次提交为 `b5a23b4`。0124 至 0182 的 59 项已经逐条核对，每个提交新增一份记录，提交信息校验与历史密钥扫描通过。交付快照和该提交的代码、测试及部署文件一致。

| 检查 | 结果与边界 |
|---|---|
| `make ci` | 末批 15 项共用一轮。静态检查、竞态测试、MQTT 引擎测试、脚本自测、覆盖率门禁与密钥扫描通过。渲染 422 个 Mermaid 图。相对 `main` 的变更行覆盖率为 88.85%（42381/47697），合并了与源码匹配的集成覆盖率 |
| `make test-integration` | 首轮 `TestProductScenario` 缺少共享脚本池配置，修复见 [0179](0179-product-integration-pools.md)。第二轮前 17 个模块通过，随后脚本容器压力用例超时。分别重跑 `services/script` 和 `test` 通过，合计 19 个模块、217 个测试包。两次全仓运行均有中断。执行期间模拟器两处测试样例标识更新，另在 `apps/simulator` 执行 `GOWORK=off go test -race -shuffle=on -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile="$TMPDIR/sim-updated.out" ./...`，17 个测试包通过 |
| `make cover-diff` | 集成测试全部结束后，用本轮单测与完整集成覆盖率重新核对，模拟器和跨服务测试使用复测数据，脚本取取消绑核后的复测数据。变更行覆盖率 90.56%（43574/48118） |
| `make lint-helm` | 4 组严格模板检查、Helm 测试包静态检查和竞态测试通过 |

**脚本压力测试需要复核。** 在 2 核配额、2 GiB 内存且容器未绑核时，`TestWorkerContainer` 内的 `TestSandboxVectors/pressure` 启动 6 个 CPU 负载进程，4 个并发会话各计划解码 5,000 次。一次普通解码返回超时，`Duration` 为 4.910689 ms，该值不能当作墙钟耗时。按 [0154](0154-p2-script.md) 设置 `IOT_TEST_SCRIPT_CPUSET=0,2` 并用 `taskset -c 0,2` 复测整个脚本模块通过。随后取消容器绑核，以原参数单跑脚本模块也通过。超时仍属间歇性风险。未调整 50、100、250 ms 时限。此处是解码压力用例，小基线里是 `EncodeRaw`，两者是否同因尚无证据。下一轮先在原配置记录 CPU 限流和父子进程管道各阶段耗时，再比较绑核结果。

#### 从哪里找代码与证据

| 入口 | 已交付内容 | 验证记录 |
|---|---|---|
| `pkg/`、`third_party/mochi-mqtt/` | 消息、会话、下行、设备和产品客户端、脚本池路由、最新值、审计、追踪、协议引擎 | 0125–0146、0167–0169、0171–0172、0174–0176、0180–0181 |
| `services/{pki,iam,apigw,product,device}/`、`apps/iotctl/` | 签发隔离、权限、转码、物模型与脚本、设备状态、调试、流与授权 | 0147–0152、0177、0179 |
| `services/{connector,processor,script}/` | MQTT 会话与提交、上行处理、防抖、重试、脚本进程隔离 | [接入](0155-p2-connector.md)、[处理](0156-p2-processor.md)、[脚本](0154-p2-script.md) |
| `services/{command,scheduler,data,push}/` | 指令状态机、持久定时器、读写分离、实时推送 | [指令](0157-p2-command.md)、[调度](0153-p2-scheduler.md)、[数据](0158-p2-data.md)、[推送](0159-p2-push.md) |
| `sdk/device-go/`、`apps/simulator/`、`test/` | Go 设备 SDK、模拟器、互通、核账、故障注入 | [设备端](0160-device-sdk.md)、[模拟器](0161-p2-simulator.md)、[跨服务用例](0165-p2-e2e.md)、[负载](0166-p2-load.md) |
| `deploy/`、`docs/ops/` | Compose、Helm、看板、告警、SLO、操作手册、升级和回滚顺序 | 0162–0164、0170、0173、0178、0182 |

#### 对照总体设计第 10 节

| 验收目标 | 本轮证据 | 缺口 |
|---|---|---|
| 10 万连接，每秒 1 万条，持续 30 分钟零丢失 | 三副本小基线完整通过。另在独立测试对端上用 10 万模拟设备运行 10 分钟，600 万条全部收到确认 | 全栈 10 万连接、脚本 G10、处理时延、分区积压与逐设备逐分钟落库核对尚待同轮通过 |
| 强杀后无幽灵在线 | 调度器分别执行 20 轮优雅退出和 20 轮强杀，最长接管约 17.64 秒。接入层单独验证了 5 万会话回收 | 分别终止 connector、processor、scheduler 并核验实际在线集合和离线记录，另测 Valkey 失联 |
| 重投与死信重放幂等 | 接入层 3 个 DOMAIN 消费者、处理器脚本重试以及指令 4 个消费者有真实中间件证据。指令重放每轮逐条比对 20 条原始事件 | 运行完整 `p2-redelivery`，同时核对落库、最新值、状态、指令修订与设备端执行次数 |
| TDengine 停机 30 分钟仍可服务且恢复后补写完整 | 已有读写隔离、熔断、补投与告警专项。恢复程序会固定各分区的待处理范围 | 停全部 taosAdapter 30 分钟，检查其他路径持续可用、15 分钟内消化积压、设备库行数相符且无死信 |
| 脚本资源耗尽时隔离其他租户 | 受限进程、超时与内存向量、单副本容量及短时内存采样已有记录 | 同池多租户、池中断恢复和满规模 G10 待验。另需单副本连续 24 小时内存测试 |

#### 最有用的实测结果

- [第三轮小基线](0166-p2-load.md) 的稳态为 2026-12-25 04:54:48 至 05:24:48（上海时间）。10,000 台在线，意外断连 0。每分钟实际 60,000 个上行计量点和 600 次下行。指令应答抵扣主动上行配额，稳态主动上行 1,782,009 条全部确认。属性 1,763,459 行、事件 164,610 行、含预热的指令日志 18,360 行，三类行数全部相符。178 个抽样通过。处理、时序写入、最新值 P99 分别为 63.35、244.16、22.95 ms。
- 第一次小基线有 2,627 台未能及时上线。调整四台接入节点的认证目标，让两台 device 分担认证。第二次下行 2 次限流、8 次未知，最新值写入 P99 为 327.40 ms，该轮无效。第三次配置三节点地址、每个 NATS 进程 3 个逻辑核的 Go 并行度，启用批次采样并避开同机编译。各次环境与代码均有变化。
- 第三次小基线于 05:12:16.971 观测到一次 `script-p1` 的 `EncodeRaw` 超时。调用耗时落在 250 至 500 ms 区间，未见同一采样周期排队或 CPU 节流异常。编码失败可回退到原 JSON。当前监控无法区分调度和管道等待。下轮先在固定负载复测，必要时增加分段耗时，保留原有资源限制和零超时要求。
- [command G1](0157-p2-command.md) 两轮分别在 5 个不同位置强杀真实服务子进程。每轮 6 条已提交指令全部终结，其中 2 条成功，4 条过期。最迟在原截止后 58.607 秒终结，低于 90 秒。使用真实 PostgreSQL、Valkey、JetStream，设备和上游使用替身。
- [开发栈](0162-p2-compose.md) 在空卷和保留卷分别通过 21 项冒烟及 15 项观测检查。[端到端](0165-p2-e2e.md) 完整复测 2 个包的 25 个顶层用例，耗时 211 秒，无失败和跳过。一次性单节点 K3s 网络策略检验符合 66 项放行和 84 项阻断。后加的 D-N-23 同名重建证书断言仅编译与静态检查通过，需复跑实栈。QoS2 摘流回写顺序修复已通过定向竞态测试，也需在最终版本回归。

### 2.4 遗留问题与后续事项

#### 下一轮的操作顺序

1. 保留 `feat/p2` 本地提交。用 `git log --oneline 8f81e07..HEAD` 查看历史。先在隔离的检出中按[开发环境说明](ops/local-environment.md)配置独立的 Compose 项目、端口、镜像标签与临时凭据。禁止对已有业务项目执行清理和故障注入。
2. 从仓库根目录运行以下回归。提交门禁的变更行统计会合并集成覆盖率。冷启动与保留卷重启各验证一次，重点复核双节点证书、脚本、接入摘流、消费者首次就绪和指令退出。

   ```bash
   mkdir -p tmp
   export TMPDIR="$PWD/tmp" GOTMPDIR="$PWD/tmp"
   make test-integration
   make ci
   make lint-helm
   make up UP_TIMEOUT=600
   make seed
   make smoke
   make verify-obs
   make e2e E2E_FLAGS="-json -p 1 -timeout 15m"
   make load SCENARIO=smoke
   ```

3. 在确认属于本轮的独立环境中按[压测手册](ops/load-test.md)收回 smoke 临时凭据。确认独立压测卷和本工作树的全部压测记录均可删除后，趁日常栈仍在运行时执行 `make load-clean`。然后停止日常栈。核对主机可用内存、磁盘、连接跟踪与文件描述符上限。每轮 10 万连接测试间至少间隔 2 分钟。复查新选主检查在空卷和保留卷上均能阻止 `nats-init` 过早执行。下列命令分步运行，每轮先检查结果再继续。

   ```bash
   make down
   export IOT_LOAD_NATS_PROCS=3
   make load-up UP_TIMEOUT=600
   make load SCENARIO=p2-baseline-10k
   make load-down
   make load-up UP_TIMEOUT=600
   make load SCENARIO=p2-baseline
   ```

4. 只在专用压测栈逐项注入故障。先查 `tmp/load/<run_id>/pipeline.json` 的 `status`，再核对 `report.json`、`queues.json` 与各项 `verify-*.json`。只把 `pass` 记为通过。保存脱敏汇总，运行目录中有应用密钥和设备凭据，禁止整体复制或提交。

   | 场景 | 执行入口 |
   |---|---|
   | 节点退出与防抖 | `make load SCENARIO=p2-connector-kill`，另运行 `make load SCENARIO=p2-debounce-kill FAULT=processor`，依次换为 `scheduler`、`valkey` |
   | 重投和重连 | `make load SCENARIO=p2-redelivery`、`make load SCENARIO=p2-reconnect-storm` |
   | 停机与列集合 | `make load SCENARIO=p2-tdengine-outage`、`make load SCENARIO=p2-data-column-sets`。联合验证推送时用 `test/load/pipeline/environment.sh exec bash test/load/push/run.sh adapter` |
   | 脚本隔离 | 依次把 `make load SCENARIO=p2-script-loop` 的场景换成 `p2-script-alloc`、`p2-script-pool-down`、`p2-script-slow`、`p2-script-medium`、`p2-script-tenant`，另按[脚本设计第 12.1 节](design/script.md)执行连续内存试验 |

5. 按 [C11](../test/load/connector/README.md)、[C9](../test/load/command/README.md) 和[专项手册](ops/load-test.md)补测单节点 5 万会话、三副本接入故障、指令重连、数据 G5–G7、推送慢客户端和黑洞。结束后执行 `make load-down`。只有确认该独立压测项目的卷和记录均可删除后才执行 `make load-clean`。

#### 上线前的独立事项

按[升级说明](ops/p2-upgrade.md)复核现有租户角色、流与消费者、证书水位、读写网络隔离、生产审计和数据库复制。单节点网络策略证据无法覆盖目标集群的 CNI、服务网格和跨节点流量。明确受 [ADR-0046](adr/0046-tdengine-reader-write-risk-acceptance.md) 限制的 TDengine 查询通道，经环境复核和审批后才能放行。新增验收和修复分别建立后续改动记录，保留本轮数据以供对照。
