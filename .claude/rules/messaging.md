---
paths:
  - "pkg/mq/**"
  - "api/proto/iot/event/**"
  - "api/testdata/events/**"
  - "deploy/nats/**"
  - "apps/iotctl/internal/natsinit/**"
  - "services/**/*consum*.go"
  - "services/**/*inbox*.go"
  - "services/**/*outbox*.go"
  - "services/**/*messag*.go"
  - "services/**/*event*.go"
  - "services/**/*ingest*.go"
  - "services/data/internal/biz/ingest/**"
  - "services/connector/internal/biz/connevent/**"
  - "services/rule/internal/service/workflow/**"
---

# 消息与消费者

- 新增 `iot.evt` 事件类型时，先升级全部读取方，再打开发布开关。data-writer 会把不认识的类型记为来源缺口，使该分区全部租户的窗口规则停止触发，见 `docs/design/p4-dataplane.md`。
- 属性事件中仅补传允许同一标识符有多个不同的采样时间。同一时刻的重复点须由 processor 在修正时间后合并，否则规则服务会把整条事件转入死信（0270、0315）。
- 按类别返回错误（MQ-49、MQ-51）：不认识的类型返回 `ErrSkip`，损坏的消息用 `Permanent`，依赖整体故障时先 `Pause` 再返回 `Hold`。依赖故障当作普通错误返回，会耗尽正常消息的投递次数。
- EVENTS 按消费者兴趣保留消息，订阅建立之前到达的消息不会补发。消费者的 `Ready` 要纳入服务的就绪检查（0177），写法参考 `services/device/server/register_consumers.go`。
- 派生消息的 ID 用 `idgen.Derive` 生成（MQ-28）。随机生成时，重投后会产生无法去重的新消息。
- NATS 授权按 durable 和定时器类型逐个书写。缺少发布权限，或消费者的 `Ready` 没有纳入就绪检查时，越权只会异步报错，服务仍显示就绪，要用 `make smoke` 检查。

## 新增事件类型或消费者

1. 在 `pkg/mq/event.go`、`pkg/mq/subject.go` 登记，新的流还要改 `pkg/mq/stream.go`。
2. 在 `api/events_sample_test.go` 登记并生成样例，不修改已有样例。
3. 更新 `docs/standards/messaging-nats.md` 的 subject、事件类型和消费者三张表。
4. 更新 `services/data/internal/biz/dlq/registry.go`。测试只核对它与上一步的表是否一致，两处都漏时不会报错。
5. 更新 `deploy/nats/nats-server.conf` 的授权和 `deploy/compose/smoke.sh` 的正反例。
6. 需要预先创建的消费者，更新 `apps/iotctl/internal/natsinit/consumers.go` 和 `deploy/compose/wait-data-consumers.sh`。
7. 更新 `deploy/helm/starling/templates/autoscaling.yaml` 和 `deploy/observability/prometheus/rules/mq.rules.yaml` 中的消费者名单。
