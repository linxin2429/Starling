# 遥测日志的启用、关闭与回退

| 项目 | 内容 |
|---|---|
| 适用 | 常规属性和事件上报的成帧链路，[设计](../design/telemetry-log.md)、[ADR-0081](../adr/0081-telemetry-default.md) |
| 默认状态 | Compose 与 Helm 默认启用。首次引导等所有读者和处理器就绪后打开全部分区，重启保留人工选择 |
| 工具 | `iotctl nats init` 建流，`iotctl nats telemetry` 登记与切换，命令见 [iotctl](iotctl.md#73-遥测日志) |
| 监控 | 看板 `iot-telemetry`，告警见[值班手册](runbooks/telemetry/README.md) |
| 验证范围 | [S0](../0370-telemetry-s0.md) 验证 NATS 三副本直接读写。生产放量前另按第 7 节核对实际部署的全链路容量 |

启用分为两层，互不替代：

- **部署配置**（各服务的 `telemetry.enabled`）决定是否建流、服务是否运行新链路。登记之后不能改回关闭：data-writer 会拒绝启动，rule-eval 不会就绪，`iotctl nats init` 会报告计划外的流。要改回关闭，必须先关闭开关、排空并更换来源代。
- **开关**决定每个分区的新上报走哪条链路，保存在 KV 中，可以随时关闭，数秒内生效，不丢数据。**平时停用只关闭开关，不改部署配置。**

```mermaid
stateDiagram-v2
  state "未启用" as Absent
  state "已建流，未登记" as Created
  state "已登记，开关关闭" as Registered
  state "部分或全部分区打开" as Opened
  state "已排空" as Drained
  [*] --> Absent
  Absent --> Created: nats init，服务启用新配置
  Created --> Registered: telemetry register
  Registered --> Opened: telemetry open
  Opened --> Registered: telemetry close
  Registered --> Drained: status --require-drained 通过
  Drained --> Absent: 封入口并更换来源代
```

## 1. 启用前的准备

1. **版本**。connector、processor、data-writer、data-api、rule-eval 和 iotctl 全部升级到支持遥测日志的同一版本，配置仍为关闭，确认运行正常。
2. **授权**。按 [NATS 规范](../standards/messaging-nats.md)第 13 节为各账号增加授权。生产的 connector 使用 scoped signing key，要同时修改它的权限模板。
3. **容量**。按 [JetStream 容量设计](../design/jetstream.md#7-遥测日志)设置 `telemetry.*_max_bytes`，把 `stream_budget_bytes` 和各节点的 `max_file_store` 提高同样的数量。
4. **监控**。确认 Prometheus 已加载 `telemetry.rules.yaml`。使用 KEDA 时，确认 `keda.prometheusAddress` 可以访问。

## 2. 打开

**新部署**。Compose 的 `nats-init` 建流，`telemetry-bootstrap` 等服务健康后用管理身份执行下面的命令，成功后 connector 才启动。Helm 不持有管理凭据，部署流水线须先按第 1 步建流，在第 2 步所有副本更新完成后执行同一条引导命令。

```bash
iotctl nats telemetry bootstrap --execute
```

引导只处理从未写过开关的来源代，全程最多等待两分钟。超时会报告缺少的读者或处理器，修复后可重跑。只要执行过开关操作，包括关闭所有分区，重跑就保留该选择。已登记但从未写过开关的环境也会自动打开。

**已有环境分步启用**。在所有副本都认识新链路之前，保持原来的部署配置。需要手工控制分区时，按以下步骤替代自动引导。

1. 用**现有来源代**建流。必须先于服务启用，否则服务校验不到流会拒绝启动。

   ```bash
   export IOT_IOTCTL_TELEMETRY__ENABLED=true
   iotctl nats init
   iotctl nats status
   iotctl nats telemetry close --all --execute
   ```

   最后一条命令在建流后、启动自动引导前写入关闭状态。只在计划保持关闭或分步启用时执行。已有分区在用且需要保留时，先用 `iotctl nats telemetry status` 核对并跳过关闭命令。

2. 启用服务配置并滚动更新。Helm 设置 `telemetryLog.enabled=true`，Compose 设置 `IOT_TELEMETRY_LOG_ENABLED=true`（同时控制建流）。此时服务只等待登记，上报仍走 UPLINK。rule-eval 还需要来源代 `telemetry.source_epoch`，取值与 processor 的 `ingest.source_epoch` 相同，不是 `latest.proof_epoch`，两种部署方式都会自动注入。
3. 等待滚动更新全部完成，核对没有旧版副本，再登记三个读者。iotctl 只能核对流和部署身份，**看不到各服务的版本**，这一步由操作者确认。旧版 data-writer 遇到新的登记会冻结来源代，滚动更新尚未完成时，旧副本可能还在运行或随时被重新拉起。

   ```bash
   for w in $(kubectl get deploy,sts -l app.kubernetes.io/instance=<release> -o name); do
     kubectl rollout status "$w" --timeout=5m || break
   done
   kubectl get pods -l app.kubernetes.io/instance=<release> \
     -o custom-columns='POD:.metadata.name,IMAGE:.spec.containers[0].image'
   iotctl nats telemetry register            # 预览
   iotctl nats telemetry register --execute
   ```

4. 等待 `iotctl nats telemetry status` 显示「可以打开开关」。它要求三个读者都已在自己的数据库中登记并开始处理全部分区，每个分区都有 processor。没有就绪时会逐项列出缺少什么。
5. 先打开一个分区，观察至少 30 分钟。

   ```bash
   iotctl nats telemetry open --partitions 0 --execute
   ```

   | 核对 | 期望 |
   |---|---|
   | `min(iot_connector_telemetry_partitions)` | 等于已打开的分区数，说明全部节点已生效 |
   | `iot_connector_telemetry_frames_total{result!="committed"}` | 不增长 |
   | 各读者落后的时长 | 接近 0。读者或处理器没有运行时这项也是 0，须同时核对各读者的 `sum by (reader) (iot_telemetry_partition_held)` 等于分区数 |
   | `iot_processor_process_duration_seconds{source="telemetry"}` 的 P99 | 不高于 `source="uplink"` |
   | 窗口聚合与规则触发 | 该分区的设备与其他分区一致，没有新增缺口 |

6. 每次增加一部分，直到全部分区。

   ```bash
   iotctl nats telemetry open --partitions 1,2,3 --execute
   iotctl nats telemetry open --all --execute
   ```

切换前后，同一设备的上报可能同时在两条链路上处理，先后顺序不保证。平台原本就不保证同一设备的消息有序（MQ-36），设备重发的去重记录由两条链路共用。

## 3. 关闭

出现故障时，先关闭再排查。关闭不需要任何前提，部署清单不一致时也能执行。

```bash
iotctl nats telemetry close --partitions 0 --execute
iotctl nats telemetry close --all --execute
```

关闭后核对两个指标，确认全部节点已生效：

```promql
max(iot_connector_telemetry_partitions)            # 应等于仍打开的分区数
max(iot_connector_telemetry_switch_age_seconds)    # 应接近 0
```

connector 每 2 秒读取一次开关，读取失败时沿用上次的结果。`iot_connector_telemetry_switch_age_seconds` 持续增大的节点没有收到关闭，按 [IotTelemetrySwitchStale](runbooks/telemetry/iot-telemetry-switch-stale.md) 处理，或重启这些节点：启动后没有读到过开关的节点走 UPLINK。

已写入日志的数据由 processor 和读者继续处理，**不要**在关闭后停用这些服务。恢复后直接重新 `open`，不需要再次登记。

## 4. 回退到旧版本

回退到的版本支持遥测日志时，关闭开关即可，保持部署配置为启用。

未登记过时，可以把服务配置改回关闭。已建的空流保留，`iotctl` 的配置保持启用。

登记之后，要回退到**不支持**遥测日志的版本，必须先排空再更换来源代。跳过排空会漏掉日志和重试流中的数据，直接启动旧版本会冻结来源代。

1. 按第 3 节关闭全部分区，确认全部节点已生效，再等待至少 10 秒，让在途的帧写完。
2. 核对全部处理完，退出码为 0 才能继续。

   ```bash
   iotctl nats telemetry status --require-drained
   ```

3. 核对各读者没有未决。重试流为空而未决不为 0 时，等待服务完成核对，见 [IotTelemetryRecordsUnresolved](runbooks/telemetry/iot-telemetry-records-unresolved.md)。

   ```promql
   max by (reader) (iot_telemetry_open_records)
   ```

4. 按第 5 节更换来源代，新来源代的部署清单不启用遥测日志，再部署旧版本。使用设备规则的环境先看第 5 节末尾的限制。软件正式发布之前不要求回退到这样的版本。

## 5. 更换来源代

适用于回退到旧版本，或日志身份矛盾（流被重建、末尾序号小于已保存的位置、原始日志缺少尚未处理的帧）。更换来源代影响全部业务流，操作前取得审批。总流程是[封存旧代并建立新边界](../design/p3-ingest-recovery.md#4-无法核实的旧代与新边界)：旧账户和旧流原样保留作为证据，新来源代使用全新的空环境，**不在原环境删除或重建流**。遥测日志增加的步骤如下。

1. 关闭全部分区，保存 `iotctl nats telemetry status` 的输出，以及两级日志、重试流和 KV 流的 `nats stream info`，与旧代的其他证据一起归档。
2. 能够排空时，按第 4 节第 1～3 步排空。身份矛盾而无法排空时，记录每个分区的最后可信位置。旧代封存后，数据服务会把旧代覆盖的范围登记为永久缺口。
3. 封闭入口，停止 connector、processor、data-writer、data-api 和 rule-eval 的全部副本。data-api 的死信重放也会写重试流，不能遗漏。
4. 按总流程封存旧代、初始化新环境并激活新来源代。继续使用遥测日志时，新环境的部署清单保持 `telemetry.enabled=true`，两级日志、重试流和 KV 随新环境一起新建，从空开始。不再使用时设为关闭。
5. 各服务改用新来源代。rule-eval 即使关闭 `telemetry.enabled`，也要设置新的 `telemetry.source_epoch`，它据此确认旧登记已经作废。没有设置时副本不能就绪，因为无法区分“已换代”和“只关闭了配置”。
6. 继续使用时，从第 2 节第 3 步重新登记。

rule-eval 在新来源代启动时，把遥测日志的旧登记到此刻记为缺口，跨越这段时间的设备窗口从缺口之后重新计时。

> **尚未解决的限制**：新环境的 `EVENTS_{p}` 也是新建的流。rule-eval 发现流的创建时间变化后，会把旧进度封存为 `STREAM_REPLACED`，停止确认全部设备事件，设备窗口也不能结算。这是现有的保护，要求先复核原流和业务进度，目前没有解除封存的工具，也不能手工改库。因此使用设备规则的环境在这个工具交付之前，更换来源代后规则服务不能恢复，第 4 节回退到旧版本同样受影响。仓库所有者已确认，正式发布之前不回退到旧版本，这一限制不阻碍打开开关。因故障重建流时仍会遇到，见[未解决的问题](../open-issues.md)。

## 6. 移除读者

读者停用后会一直阻止裁剪，直到日志写满。三个必需的读者只有在开关全部关闭后才能移除，移除后不能再打开开关。移除其他读者前，先停止它的全部副本。它没有处理的帧随后会被裁剪，无法恢复。

```bash
iotctl nats telemetry remove-reader --reader <读者>             # 预览，输出未处理的帧数
iotctl nats telemetry remove-reader --reader <读者> --execute
```

## 7. 放量前的复测

生产放量前，用真实的处理器和读者在目标硬件上验证下列指标。这里包含业务处理、存储与追赶，范围大于单盘 NATS 直接读写的 S0。

**环境**：三台主机各运行一个 NATS 节点，使用各自独立的 NVMe，存储目录不与其他负载共用磁盘。流为三副本。connector、processor、data-writer、rule-eval、TDengine、PostgreSQL 和压测端不在这三台主机上运行。记录 CPU 型号、磁盘型号、内核、NATS 版本和 `GOMAXPROCS`。

**负载**：每秒 10 万条常规属性上报，均匀分布在 8 个分区，全部分区已打开。报文大小与字段接近真实设备。预热 5 分钟后连续计量 30 分钟。压测端结果为 `invalid` 时重做，不能采用。

| 项目 | 通过标准 | 测量方法 |
|---|---|---|
| NATS CPU | 三个节点合计不超过 6 核，取计量期平均 | 操作系统的进程 CPU 时间，三台相加 |
| 设备确认时延 | PUBACK 的 P99 低于 100 ms | `iot_simulator_uplink_commit_duration_seconds` |
| 到读者的时延 | P99 低于 150 ms | 测量工具（见下）取读到时刻与上报 `receive_time` 之差，各主机的时钟误差不超过 5 ms |
| 整体停顿 | 没有超过 250 ms 的停顿 | 同一测量工具记录全部分区都没有新帧的时段。Prometheus 每 15 秒抓取一次，看不到这种停顿 |
| 完整性 | 发送、确认与落库条数一致，没有缺口和未决 | `make load` 的核对结果、`iot_telemetry_gaps_total`、`iot_telemetry_open_records` |
| 单分区余量 | 停止 processor 2 分钟后，落后量在 5 分钟内回到 0 | `iot_telemetry_reader_lag_frames` 与 `iotctl nats telemetry status` |

测量工具只读标准化日志，不登记位置，也不影响裁剪。它相当于第四个读者，会给 NATS 增加少量负载，结论因此偏保守。预热结束后在压测端主机运行，口令从 `IOT_NATS_IOTCTL_PASSWORD` 读取：

```bash
IOT_LOAD_TELEMETRY_SERVERS=nats://<节点1>:4222,nats://<节点2>:4222,nats://<节点3>:4222 \
IOT_LOAD_TELEMETRY_REPORT=$PWD/tmp/telemetry-probe.json \
  go test -count=1 -tags e2e -timeout 1h -v -run '^TestTelemetryProbe$' ./test/load/telemetry
```

默认计量 30 分钟，标准化日志的记录速率低于每秒 9.5 万条时判为负载不足，可用 `IOT_LOAD_TELEMETRY_DURATION` 和 `IOT_LOAD_TELEMETRY_RATE` 调整。报告同时给出每帧条数和压缩后每条的字节数。

- 每种配置至少做 3 轮，全部通过才算通过，不能只取没有停顿的轮次。同时用相同负载测一轮关闭开关的现有链路，作为对照。
- 同时记录报告中的每帧条数、每条字节数和各节点的磁盘写入量，用来修订[容量](../design/jetstream.md#7-遥测日志)。
- 任何一项不通过时停止放量，并把原始数据和结论写入改动记录。通过后才能按第 2 节逐分区打开。

## 8. 本地环境

```bash
make up
iot() { docker compose --project-directory deploy/compose --env-file deploy/compose/.env \
  --profile infra --profile demo run --rm --no-deps -T nats-init "$@"; }
iot nats telemetry status
make smoke
```

本地默认容量合计约 1.6 GiB，按每秒 100 条估算。压测环境按每秒 1 万条配置。登记之后不能把变量改回 `false`，暂停使用时执行 `close`。需要回到未启用状态时，重建整套本地数据，步骤见[本地全栈环境](local-environment.md#2-快速开始)。
