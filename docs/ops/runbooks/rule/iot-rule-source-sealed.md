# Runbook · IotRuleSourceSealed

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleSourceSealed` |
| 所属服务 | `rule-eval` |
| 严重级别 | critical |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule`，面板「已封存的来源」 |
| 关联 SLO | 无 |
| 最后验证 | 2027-01-01，promtool 合成序列测试。第 5、6 节在隔离的 Compose 环境实跑，包括流重建与连错 NATS。Kubernetes 下只验证了容器内执行的命令，生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleSourceSealed
  expr: |
    max by (stream,durable) (iot_rule_source_sealed) > 0
  for: 1m
  labels:
    severity: critical
    service: rule
  annotations:
    summary: "规则来源已封存，处理结果不能登记"
    description: "{{ $labels.durable }} 在 {{ $labels.stream }} 上的进度与现有流不符，处理结果不能登记，窗口规则停止判断，不会自动恢复。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-source-sealed.md"
```

## 2. 含义

规则服务登记的进度不能再用于现有的流，为避免误判而不再登记处理结果。原因有两种：

- `STREAM_REPLACED`：流的创建时间与登记的不同。流被删除后重建，或服务连到了另一套 NATS。
- `UNLOCATED_LOSS`：NATS 报告丢失了消息，但说不出是哪些。

指标只在封存期间有序列，解除封存后消失。

## 3. 影响

| 流 | 影响 |
|---|---|
| `EVENTS_{p}` | 该分区的窗口规则停止判断，包括缺报、持续和计数。一条上报命中的规则一起提交：其中有窗口规则时，全部等到恢复之后才判断，没有窗口规则时照常触发。消息不能确认，留在流中，超过保留期后丢失 |
| `TELEMETRY_{p}` | 该分区来自遥测日志的上报不再参与规则判断 |
| `DOMAIN`、`TIMERS` | 原因为 `STREAM_REPLACED` 时，对应的消费者停止领取，告警回流、通知回执、授权失效或定时器停止推进。原因为 `UNLOCATED_LOSS` 时，运行中的副本照常处理，重新启动之后才停止领取 |

一个 `EVENTS_{p}` 封存时，其他分区继续处理，但明显变慢：封存分区的消息不能登记，每次重试都使整个 `rule-eval` 暂停约 1 秒，其他分区约 2～3 秒才处理一批，流量大时会积压。发现流不同的副本会自行重启一次，重启后全部 `EVENTS_{p}` 都封存时不再领取。`/readyz` 不受影响，仍返回 200。

封存期间不要重启副本，第 6 节第 2 步要求的那一次除外。`EVENTS_{p}` 封存分区的消息已经领取而不能确认，副本每退出一次，它们就消耗一次投递。处理 5 次后，第 6 次投递直接转入死信，恢复之后须人工重放。原因为 `UNLOCATED_LOSS` 时，重新启动还会使 `DOMAIN`、`TIMERS` 的消费者停止领取。

## 4. 严重级别与响应时限

critical。5 分钟内确认，目标 30 分钟内查明原因。

## 5. 排查步骤

1. 按部署方式定义 `rule`，以 `rule-eval` 的镜像、配置和账号执行一次性命令。后续步骤两种部署相同。

   Compose，在仓库根目录执行：

   ```bash
   dc() {
     docker compose --project-directory deploy/compose --env-file deploy/compose/.env \
       --profile infra --profile demo "$@"
   }
   rule() { dc run --rm --no-deps -T rule-eval "$@"; }
   ```

   Kubernetes，在运行中的副本内执行，不另建 Job：

   ```bash
   ns=<命名空间> release=<发布名>
   rule() {
     kubectl -n "$ns" exec "deployment/$release-rule-eval" -- \
       /usr/local/bin/app --config /etc/iot/rule.yaml "$@"
   }
   ```

2. 列出封存的来源。命令只读，可以反复执行。

   ```bash
   rule source-recovery inspect > sealed.json
   jq -r .nats sealed.json
   jq -r '["流","消费者","原因","登记的流","现有的流","已完成","现有末尾","处理","说明"],
     (.sources[] | [.stream, .durable, .reason, .registered.created, (.current.created // "-"),
       .completed, (.current.last // "-"), .action, (.note // "-")]) | @tsv' sealed.json | column -t -s $'\t'
   ```

3. 核对第一行输出的 NATS 地址。最近改过配置或发布过版本时，连到另一套 NATS 是最可能的原因。地址不对时，先改正，按第 6 节第 1、2 步确认并重新启动，再重新执行上一步。
4. 地址正确而 `处理` 为 `REPLACE_STREAM`，说明流确实已经重建。在 NATS 审计与变更记录中查找同一时段的 `STREAM.DELETE`、`STREAM.CREATE` 和恢复操作，先制止再次重建。

## 6. 处置

恢复命令解除封存，并把上次核对到此刻的上报记为缺口，跨越缺口的窗口重新计时。它没有反向操作：NATS 地址不对时执行，会丢掉正确的进度。不能恢复的来源会跳过，不影响其他来源，原因在输出的 `note` 中。

| `处理` | 含义 | 操作 |
|---|---|---|
| `REPLACE_STREAM` | 流已更换，登记换成现有流，从头处理 | 确认地址正确、流确实已重建后恢复 |
| `KEEP_POSITION` | 流没有更换，此前连错过 NATS，保留已处理的位置 | 确认全部服务的地址都已改正，并按第 2 步重新启动全部 `rule-eval` 后恢复 |
| `REBUILD_STREAM` | 流不存在，或 NATS 仍在报告丢失。跳过 | 联络 NATS 值班。已登记基线的流不能在原环境重建，须[更换来源代](../../telemetry-log.md#5-更换来源代)，之后重新执行第 5 节 |
| `CHANGE_EPOCH` | 遥测日志的流。跳过 | 按[更换来源代](../../telemetry-log.md#5-更换来源代)处理 |

1. 确认全部服务都连到正确的 NATS。规则服务连错时，其他服务往往也用了同一份配置。恢复之后仍写到另一套 NATS 的上报不在缺口之内，缺报可能误报。

   在正确的 NATS 上列出已连接的服务和连接数。缺少的服务没有启动，或连到了别处。集群的每个节点只列出连到自己的连接，要逐个节点查询后合并。Kubernetes 下先在另一个终端转发一个节点的监控端口，查完再换下一个：

   ```bash
   kubectl -n <NATS 的命名空间> port-forward pod/<NATS 节点> 8222:8222
   ```

   ```bash
   curl -fsS 'http://127.0.0.1:8222/connz?limit=4096' | jq -r '.connections[].name' | sort | uniq -c
   ```

   再核对配置，结果中只应出现正确的地址。

   ```bash
   # Compose
   grep -rnoE 'nats://[^" ,]+' configs deploy/compose/docker-compose.yaml
   # Kubernetes
   kubectl -n "$ns" get configmap -o json | jq -r '.items[] | .metadata.name as $n
     | (.data // {})[] | scan("nats://[^\"\\s,\\]]+") | [$n, .] | @tsv' | sort -u
   ```

2. 改正过 NATS 地址，或有任何一条是 `KEEP_POSITION` 时，先重新启动全部 `rule-eval`，再从第 5 节第 2 步重新核对。只需要一次：重新启动不会解除封存，重新核对后仍是 `KEEP_POSITION`，地址改正之后已经重新启动过的，直接进行下一步。其他情况跳过这一步。

   ```bash
   # Compose
   dc up -d --no-deps --force-recreate --wait rule-eval
   # Kubernetes
   kubectl -n "$ns" rollout restart "deployment/$release-rule-eval"
   kubectl -n "$ns" rollout status "deployment/$release-rule-eval" --timeout=10m
   ```

   断线后自动重连到另一套 NATS 的副本，会保留在那里领取的消息。它在那里巡检过就会自行退出，还没有巡检就连了回来时看不出异样，恢复之后会把那些消息的序号记到现有流上，以后相同序号的上报会被当成已经处理。重新启动可以清除它们。

3. 确认没有旧版本的 `rule-eval`。不带恢复命令的版本登记时不核对流的身份，恢复后仍可能把旧流的序号记到新流上，让窗口以为新上报已经处理。全部副本的镜像须相同，并且就是上面执行命令的版本。

   ```bash
   # Compose
   dc ps --format '{{.Name}}\t{{.Image}}\t{{.Status}}' rule-eval
   # Kubernetes
   kubectl -n "$ns" get pod \
     -l "app.kubernetes.io/instance=$release,app.kubernetes.io/name=rule-eval,app.kubernetes.io/component=serve" \
     -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.containerStatuses[0].imageID}{"\n"}{end}'
   ```

4. 执行恢复。`--operator` 填操作人标识，写入审计，限字母、数字和 `._-`。

   ```bash
   rule source-recovery apply --expect "$(jq -r .digest sealed.json)" --operator <操作人>
   ```

   输出是恢复之前的状态，留作记录。报「摘要不符」时，登记或流在核对之后又有变化，从第 5 节第 2 步重新核对，不要直接换用新摘要。其他错误排除后用同一摘要重试，已经成功的不会再执行一次。有来源被跳过时，成功之后再用同一摘要执行也会报「摘要不符」，重新核对时只剩跳过的来源，说明其余已经恢复。

5. 确认恢复。再次执行 `inspect`，`sources` 应为空，或只剩 `REBUILD_STREAM` 和 `CHANGE_EPOCH`。重复执行 `apply` 没有影响。

   ```bash
   rule source-recovery inspect
   ```

   约一分钟内，下面第一条查询不再有结果，第二条全部为 0：

   ```promql
   max by (stream, durable) (iot_rule_source_sealed)
   max by (consumer, stream) (iot_mq_consumer_stream_paused{consumer=~"rule-(eval|timer|alarm|notify|security)"})
   ```

   恢复之后不需要再重启副本。流被删除时，连接着的副本当时就会自行重启。与 NATS 断开期间流被重建，或重连到了另一套 NATS 的副本，在下一次巡检时退出一次，由编排重新启动，日志为「规则来源的流与本副本启动时不同，须重新启动」。反复重启才需要排查。

6. 查看登记的缺口。用只读账号 `rule_ro` 连接 `iot_rule`。来源进度属于平台保留租户，查询前必须先设置租户，否则报 `unrecognized configuration parameter "app.tenant_id"`。

   ```sql
   BEGIN READ ONLY;
   SELECT set_config('app.tenant_id', '00000000-0000-7000-8000-000000000001', true);
   SELECT stream_name, durable, stream_since, completed, tail_seq, partition_gap_end
   FROM rule_source_progress WHERE gap_reason = 'STREAM_RECOVERED' ORDER BY stream_name, durable;
   ROLLBACK;
   ```

   接收时刻晚于 `partition_gap_end` 的上报照常参与判断。

不要手工修改或删除 `rule_source_progress`：清空登记后，重建之前的上报会被当成没有上报，造成误报。

## 7. 升级路径

说不清流为什么变化、恢复后再次封存，或出现 `REBUILD_STREAM` 时，立即联络规则服务负责人和 NATS 值班。`EVENTS_{p}` 封存时同时通知架构负责人，并告知受影响的租户规则已停止触发。

## 8. 事后

保存 `sealed.json`，记录封存时段、受影响的分区和重建原因。核对该时段内应触发而没有触发的规则。恢复前后的进度、摘要与操作人在平台审计中，动作为 `source_progress.recovered`。

## 9. 相关链接

[服务值班入口](README.md) · [缺口与恢复](../../../design/rule.md#105-来源缺口与恢复) · [更换来源代](../../telemetry-log.md) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
