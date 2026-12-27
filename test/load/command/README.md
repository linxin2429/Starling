# 指令下行专项

本专项覆盖 [command 设计的 C9、G4 和 G8](../../../docs/design/command.md)，同时核对 [网关的 33 秒截止时间](../../../docs/design/apigw.md) 与 [IAM 审计容量](../../../docs/design/iam.md)。测试使用 SIM-6 的独立本机压测环境。运行过程会建立测试租户、应用、产品与设备，向其写入真实指令和审计。

## 运行

遵循 [SIM-6](../../../docs/ops/load-test.md) 的宿主机要求，先准备好 `make load-up` 启动的独立环境。请在仓库根目录执行。

```sh
test/load/pipeline/environment.sh exec test/load/command/run.sh quick
test/load/pipeline/environment.sh exec test/load/command/run.sh full
```

- `quick` 以每秒 16 条运行四段各 5 秒，保留真实的 30 秒超时和迟到应答，共 320 条指令。省略十万设备重连和年度容量估算。成功时退出码为 0，报告的 `acceptance` 始终为 `false`。
- `full` 在资源准备完成后约需 39 分钟。共发出 487920 条指令，另在稳态时并行运行 `p2-reconnect-storm`。首次准备十万台设备的耗时另计。
- 脚本继承项目互斥锁，要求日常项目停止。发送端使用本地已构建的 command 镜像运行只读挂载的驱动程序，每个容器仅通过标准输入接收自己的设备 ID 和签名密钥。正常退出或收到中断信号时会停止设备与发送端。复测可复用准备好的独立资源。
- `make load-down` 保留独立卷和报告。`make load-clean` 会删除这些数据，请先留存需要的结果，禁止复制应用凭据与设备密钥。

## 负载

`p2-command.yaml` 用于 simulator 的资源准备与校验。8 个租户各有一个应用和 64 台使用 `json4` 物模型的真实 SDK 客户端。设备轮流接入四个本机 MQTT 节点。8 个发送容器经 Compose 内部网络调用同一个 apigw，各自按 AK/SK 签名。峰值每应用与每来源 IP 125 条/秒。网关默认的单 IP 上限和 SIM-6 配置的单应用上限均为每秒 200 条。

| 阶段 | 速率 | 时长 | 操作 |
|---|---:|---:|---|
| sync | 100/s | 1 分钟 | 同步 echo，设备立即应答 |
| steady | 100/s | 30 分钟 | 60% 属性设置、20% 异步 slow、20% 同步 echo，另启动十万设备重连场景 |
| peak | 1000/s | 5 分钟 | 沿用稳态指令比例 |
| timeout | 32/s | 1 分钟 | 同步 count，设置 30 秒超时，设备在 35 秒时应答 |

各阶段间隔 5 秒。按全局序号和绝对起点计算每个请求的时刻，超过计划 100 毫秒或发送方达到并发上限的请求计为漏发。发送方只发一次请求。速率不足、类型配比不符或任何北向请求失败均使本次核对失败。

## 结果与口径

命令输出报告目录 `tmp/load/p2-command-<运行编号>/`。仅当完整运行以 0 退出且 `report.json` 的 `acceptance` 为 `true` 时，才能据此记录通过。启动前置条件失败可能没有报告。报告不包含签名密钥、设备凭据和报文正文。

- `phases` 按全部发送端合并后的原始微秒样本排序，以向上取整的秩计算 P99 和 P99.9。计时包含签名、HTTP、网关和服务处理。sync 的 P99 必须低于 300 毫秒。timeout 仅接受来源为 `command.iot`、携带合法指令名的 HTTP 504 和 TIMEOUT，要求最大绝对误差低于 200 毫秒，P99.9 低于 33 秒。
- `executed` 和 `repeated` 来自设备 SDK 实际业务回调。`terminal` 在专属租户和产品内核对所有指令的状态、设备应答和创建审计。正常指令须成功，超时指令在补记应答码 200 后仍为 TIMEOUT，每条仅执行一次。
- `postgres` 记录各阶段命令库提交数、指令插入数、指令更新数及 outbox 插入数的每秒增量。取阶段起止各延后 1 秒的两次快照，按实测时间差计算。指令表汇总叶子分区，提交数还包含该库的读取和后台事务。仅在独立本机环境中使用配置提供的 PG 管理账号，连接强制默认只读，统计结果只包含汇总数值。
- `reconnect.run` 指向并行场景编号，依据连接流水中实际的 reset 和随后成功上线的设备核对规模与跨度。要求十万设备在 60 秒内重新上线（跨度允许 1% 误差），且在最后一次上线后 60 秒内，8 个 EVENTS 分区的 `command-status` 待投递和待确认之和归零，重连期间投递数覆盖重连规模。
- `queues.json` 保存每秒一次的 JetStream 采样。`queues` 汇总积压、AUDIT 最大占比和 `iam-audit` 清空时间。审计积压应于最后一段的计划超时结束后 5 分钟内清空。AUDIT 占用应不超过 50%，Prometheus 中相应消费方的 DLQ 计数应无增长。缺少该指标会使核对失败。
- `audit` 取开始前和结束后 `audit_log` 全部叶子分区 `pg_total_relation_size` 和行数增量，得到含索引的平均行大小。报告按每秒 10 条 command 审计及计入其他业务后的每秒 15 条分别折算日增量、365 天总量，并给出与每条 1500 字节估值的比率。跨分区维护或其他并发写入会影响物理增量，超过原估值 1.5 倍时按 IAM B.7 复核。

## 独立测试

以下命令在仓库根目录运行。集成测试仅使用临时 PostgreSQL、JetStream 和本机回环上的 MQTT 测试代理。

```sh
go test -race -count=1 ./test/load/command
go test -race -count=1 -tags integration ./test/load/command
```
