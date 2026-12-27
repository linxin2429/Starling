# 0150 数据面流容量与最小权限

| 项目 | 内容 |
|---|---|
| 编号 | 0150 |
| 日期 | 2026-12-24 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [实施计划](0124-p2-implementation-plan.md)、[组件设计](design/data-plane.md) T2-17、[共享契约](design/data-plane.md) |

## 一、计划

### 1.1 背景与目标

根据 T2-17 的验收要求，为 P2 核心数据链路交付数据面流容量与最小权限。

### 1.2 范围

本次涉及 iotctl、NATS、Valkey 和基础告警及配套测试。遵循已确定的 P2 范围，跨组件部署验证在联调时执行。

### 1.3 方案要点

校验流预算，按用户区分读写和模拟流量，按流和暂停状态告警。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务与配置 | iotctl、NATS、Valkey 和基础告警 |
| API / proto 与事件契约 | 使用现有 P2 契约与权限约定 |
| 数据库 / 迁移与部署 | 按 T2-17 对应设计实施，独立核对升级兼容性 |

### 1.5 风险与回滚

重点防范变更影响现有调用方。先在隔离环境验证，异常时关闭新增入口，回退对应应用与配置，保留已写入的数据，迁移只前滚。

### 1.6 验证方式

init 与 status、授权正反例、规则测试及冒烟。提交前运行 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0150-p2-streams-acl.md` | 本记录 |
| 新增 | `deploy/compose/init-data-plane.sh`、`scripts/data-plane-env-test.sh` | 生成独立开发口令，复用已有的重放账号，检查重复、异常输入和轮换 |
| 新增 | `docs/ops/runbooks/mq/iot-mq-data-plane-buffer-low.md`、`docs/ops/runbooks/data/iot-data-events-buffer-low.md` | 两类数据面缓冲告警处置 |
| 修改 | `apps/iotctl/internal/{cli/nats{,_test}.go,config/config.go,natsinit/natsinit{,_test}.go}`、`configs/iotctl/dev.yaml` | 纳入所有流的容量、初始化与状态核对 |
| 修改 | `Makefile`、`deploy/compose/{.env.example,docker-compose.yaml,smoke.sh}` | 注入口令，按身份跑最小权限正反例 |
| 修改 | `deploy/nats/nats-server.conf`、`deploy/valkey/{start.sh,valkey.conf}` | 调整存储上限，按服务划分发布、订阅、消费者操作和键权限 |
| 修改 | `deploy/observability/prometheus/rules/{mq.rules.yaml,tests/mq.rules.test.yaml}` | 按流族设置缓冲窗口，消费者积压告警识别熔断暂停 |
| 修改 | `docs/design/jetstream.md`、`docs/standards/observability.md`、`docs/ops/{iotctl,local-environment}.md` | 对齐流容量、权限和命令 |
| 修改 | `docs/ops/runbooks/mq/{README,iot-mq-stream-buffer-low,iot-mq-consumer-backlog-growing,iot-mq-consumer-no-ack,iot-mq-dlq-messages}.md`、`docs/ops/runbooks/infra/iot-infra-nats-jetstream-storage-high.md` | 更新判断阈值、故障处置和授权示例 |

### 2.2 与计划的偏差

本机以单副本分配 10,208 MiB 的流上限，预算为 10 GiB，另给 JetStream 留出空间。开发账号首次使用时随机生成口令，原 data-api 账号继续使用旧值。对真实流验证发布授权时指定错误的目标流，核对 JetStream 的拒收原因，避免向设备链路写入测试消息。

### 2.3 验证结果

- 在 `apps/iotctl` 分别执行 `GOWORK=off go test -race -shuffle=on -count=1 -cover ./internal/{natsinit,config,cli}`、`GOWORK=off go test -race -tags integration -count=1 -cover ./internal/natsinit`，均通过。单测覆盖率依次为 98.5%、100%、91.9%，集成测试覆盖率 98.5%。定向 golangci-lint 无告警。
- `scripts/data-plane-env-test.sh`、NATS 2.15.2 的 `nats-server -t` 通过。在独立 Compose 项目执行 `make env`、`docker compose --profile infra up -d --wait nats valkey`、`iotctl nats init` 和 `iotctl nats status`，再运行 `smoke.sh` 的 `check_valkey_acl` 与 `check_nats`，读写、拒绝及跨服务隔离断言均通过，测试项目已移除。
- Prometheus 3.16.0 执行 `promtool test rules /rules/tests/mq.rules.test.yaml` 通过，覆盖 EVENTS 30 分钟、UPLINK 15 分钟、TIMERS 和 TRACE 10 分钟缓冲，以及消费者暂停和恢复。

按 0165 的首轮分组，在独立双节点 Compose 环境中执行 `make e2e`。`TestSmokeDependencies` 通过，未跳过。另执行 `make smoke`，确认账号权限、流容量和关键服务的读写边界。

在独立工作树执行 `make ci` 通过，包含静态检查、文档渲染、竞态测试和覆盖率门禁。

### 2.4 遗留问题与后续事项

本机用量不能推算生产容量。三副本运行及稳态、停机后的真实缓冲时长见 0166。SCRIPT_RETRY 的独立比例告警和各业务服务告警见 0164。
