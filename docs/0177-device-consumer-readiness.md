# 0177 device 首次就绪等待全部事件消费者建立

| 项目 | 内容 |
|---|---|
| 编号 | 0177 |
| 日期 | 2026-12-25 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md)、[0152](0152-p2-device.md)、[0155](0155-p2-connector.md) |

## 一、计划

### 1.1 背景与目标

EVENTS 按消费者兴趣保留事件。空环境首次启动时，若 device 在状态消费者创建前已被判为就绪，先到的设备状态可能失去订阅者。首次就绪应保证 device 的两个事件消费者已完成 durable 创建。

### 1.2 范围

修改 device 服务的事件消费者装配、就绪检查与相关测试，核对设计文档的就绪说明。Compose 的服务启动次序由部署记录另行处理。

### 1.3 方案要点

复用 0155 提供的 `mq.Consumer.Ready()`，等待八个 EVENTS 分区的 `device-status` 和 DOMAIN 的 `device-dom-product` 全部完成首次创建。保留原有依赖检查，首次创建后短暂暂停拉取不改变就绪状态。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | device 的首次就绪条件收紧 |
| API / proto | 不改变接口或消息字段 |
| 数据库 / 迁移 | 无变更 |
| 事件契约 | 保持现有 stream、durable 与过滤条件 |
| 配置 / 部署 | 复用已有就绪探针，无新增开关 |

### 1.5 风险与回滚

创建 durable 失败时服务无法就绪，应检查 NATS 权限和 stream 配置。可回退本次服务改动，回退后首批状态事件仍需在确认订阅建立后再发布。

### 1.6 验证方式

对不同消费者的首次就绪顺序、依赖故障与真实 durable 清单进行定向验证。执行局部 lint、竞态测试并在提交前执行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0177-device-consumer-readiness.md` | 本记录 |
| 新增 | `services/device/server/register_consumers_test.go` | 分别模拟两个消费者先就绪，验证存活检查与 NATS 故障、恢复行为 |
| 新增 | `services/device/server/consumer_readiness_integration_test.go` | 用独立 JetStream 的消费者配额控制 DOMAIN 和 EVENTS_7 的创建时机，验证真实就绪探针和八个分区 |
| 修改 | `services/device/server/register_consumers.go` | 向已有健康检查注册两个首次就绪信号，保留数据库与 NATS 检查 |
| 修改 | `docs/design/device.md` | 区分消费者首次启动条件和持续依赖检查 |

无删除文件。

### 2.2 与计划的偏差

无偏差。没有新增依赖，部署启动次序另行记录。

### 2.3 验证结果

以下命令在 `services/device` 下以 `GOMAXPROCS=1 taskset -c 9,11` 执行。

- `golangci-lint run --allow-parallel-runners ./server` 与 `golangci-lint run --build-tags=integration --allow-parallel-runners ./server` 均通过，零告警。
- `go test -race -count=1 -run '^TestConsumerStartup$' -coverprofile="$TMPDIR/readiness-unit.out" ./server` 通过。
- `go test -race -count=1 -tags integration -timeout=3m -coverprofile="$TMPDIR/readiness-cover.out" -run '^Test(ConsumerStartup|ConsumerReadiness|ReadyWithoutObjectStorage|ComponentsOutboxRelayAndBroadcasts)$' ./server` 通过，耗时 39.791 秒，覆盖本次新增的全部可执行语句。真实 NATS 和业务库均健康时，两个消费者等待创建、仅 DOMAIN 创建完成、最后一个 EVENTS 分区创建完成三个阶段的 `/readyz` 依次返回 503、503、200。等待期间 `/healthz` 返回 200，暂停已创建的 DOMAIN 消费者不阻止首次就绪。

另用仓库 Markdown 规则定向检查本记录和设备设计，`markdownlint-cli2` 零告警。

按本次交接要求，与收尾批次共用完整交付快照的 `make ci` 结果。静态检查、文档渲染、竞态测试、覆盖率门禁与密钥扫描通过。

### 2.4 遗留问题与后续事项

首批状态发布端须等待 device 首次就绪。运行中的消费积压与暂停仍由监控观察，首次就绪检查不持续轮询 JetStream。
