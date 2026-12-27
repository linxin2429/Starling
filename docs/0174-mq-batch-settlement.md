# 0174 批量消费确认与损坏消息隔离

| 项目 | 内容 |
|---|---|
| 编号 | 0174 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [T2-1](design/data-plane.md#161-t2-1-pkgmq-增强)、[消息规范](standards/messaging-nats.md) MQ-48 至 MQ-50、MQ-58 至 MQ-60、[data 设计](design/data.md) 第 5.6、6.9 节、[0125](0125-mq-p2.md) |

## 一、计划

### 1.1 背景与目标

批量处理器返回后，逐条同步等待死信发布回执会耗尽同批其他消息的确认时间。原始事件缺少必填头时，通用发布校验还会拦住死信转存。需要使健康消息能及时确认，损坏的原始事件能被隔离和检查。

### 1.2 范围

- 覆盖 `pkg/mq` 的批次收尾、死信转存及定向单测和集成测试，核对 data-api 的死信租户与重放限制。
- 保持对外发布校验、消费者重试策略、暂停与恢复语义、重放授权和各服务的消息处理契约。

### 1.3 方案要点

- 先处理保留与无需等待死信回执的结果。为仍未确认的死信控制等待时间，避免阻塞退出或使同批消息因排队而超过 AckWait。
- 死信只由消费者构造并投向其固定的死信 subject。保留原始消息体和业务头，不填补缺失的身份信息，去掉仅作用于原流的发布控制头。确认写入成功后才终止原投递。
- 验证死信中的损坏头不会被当作合法租户或事件凭据，检查重放入口现有的登记表和租户限制。普通发布仍严格检查必填头。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 批量消费者在死信回执延迟或缺失时及时交还处理结果，data-api 可检查损坏消息 |
| API / proto | 不新增公开发布入口 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 沿用原消息与 MQ-58 死信头 |
| 配置 / 部署 | 无新增设置或权限 |

### 1.5 风险与回滚

确认过早会丢失不可恢复的消息，确认过晚会引起重复投递。按消息保留确认结果，借助已有死信去重键吸收回执丢失后的重发。回滚时先停止受影响的消费者，核对待确认及死信数，保留原 durable。

### 1.6 验证方式

使用进程内及容器 JetStream 验证批次含坏消息、死信发布无回执、确认超时与暂停、损坏身份头的转存和重放限制。执行竞态测试、覆盖率统计和静态检查，提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0174-mq-batch-settlement.md` | 本记录 |
| 新增 | `pkg/mq/settle.go` | 单条和批量共用错误分类、确认决定与指标。批内需要转存的消息先续期，整批用同一时限等待死信回执 |
| 新增 | `pkg/mq/settle_test.go`、`pkg/mq/settle_integration_test.go` | 损坏的消息头、补转来源、错误的目标流、回执丢失时同批确认、停机与重启去重 |
| 修改 | `pkg/mq/batch.go`、`pkg/mq/consumer.go` | 先保留 Hold 和确认无需等待回执的消息。核对通告消费者、投递序号和次数，固定转存目标流与死信头 |
| 修改 | `pkg/mq/publisher.go` | 分开普通事件校验与内部传输，允许消费者隔离缺头的原事件 |
| 修改 | `pkg/mq/event.go` | 只接受唯一且采用标准 UUID 形式的租户头 |

没有删除文件。

### 2.2 与计划的偏差

原流的预期序号、TTL、调度和汇总写入条件会影响死信流，转存时移除这些发布控制头并将预期流设为 `DLQ`。保留全部原始事件头，包括重复的租户头，便于检查损坏原因。缺少或重复的身份字段不会被修复为可信数据。data-api 重放入口拒绝非法和重复的租户头，由 0158 同步覆盖。

批内死信转存并发上限为 8，等待上限为半个 AckWait 且最长 10 秒。回执按到达情况逐条处理，死信进入 DLQ 的顺序可能与原流不同，保留原流序号。退出时消费者等待本批所有转存协程结束，不向调用方暴露新的后台任务。

### 2.3 验证结果

在 `pkg` 模块使用 `GOWORK=off` 和 `GOMAXPROCS=2` 验证。

- `go test -p 1 -race -count=1 -shuffle=on -covermode=atomic -coverprofile="$TMPDIR/0174-current-unit.out" ./mq` 通过，语句覆盖率 96.5%。
- `go test -p 1 -race -count=3 -shuffle=on -run '^Test(DeliveryTenantHeader|ConsumerQuarantinesBrokenHeaders|BrokenAdvisorySource|BatchDisconnectBeforeRenewal|BatchMissingDLQAck)$' ./mq` 三轮通过。
- `go test -p 1 -race -count=1 -shuffle=on -tags integration -covermode=atomic -coverpkg=./mq -coverprofile="$TMPDIR/0174-current-it.out" ./mq` 通过，语句覆盖率 96.5%。NATS 2.15.2 验证损坏的头与正文原样转存、指定流之外的接收被拒、错误消费者的通告被丢弃以及转存前断线后由另一消费者接管。12 条死信回执丢失时，同批正常项和跳过项均得到确认，重启后流中按原序号各有且只有一条死信。
- `golangci-lint run -j 1 --allow-parallel-runners --build-tags integration ./mq` 零告警。

在 `services/data` 模块使用 `GOWORK=off` 运行 `go test -p 1 -race -count=1 -run '^Test(ReadAndReplay|MalformedHeaders|DLQTenantHeaders)$' ./internal/data/dlq` 通过。损坏、重复或显式为空的租户头均不能重放，平台事件可省略该头。

按本次交接要求，与收尾批次共用完整交付快照的 `make ci` 结果。静态检查、文档渲染、竞态测试、覆盖率门禁与密钥扫描通过。

### 2.4 遗留问题与后续事项

原流到达 MaxDeliver 后仍依赖既有通告补转机制。若死信流在原投递和通告补转时都不可写，运维需核对告警、原流序号与死信流记录。
