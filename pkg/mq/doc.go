// Package mq 是平台访问 NATS JetStream 的唯一入口（docs/standards/messaging-nats.md，MQ-02）。
//
// 提供的能力：
//
//   - 连接：Config / Connect / Conn，含重连指标、健康检查、订阅生效确认 Flush 与关闭时 drain；
//   - stream：设计文档 §5.4 的全部标准 stream 构造函数，EnsureStreams（幂等创建或更新）与 VerifyStreams（启动校验），
//     StreamUsage、ConsumerAckFloor 与 DLQ 的统计、读取和删除；
//   - subject：各类 subject 的构造函数、校验（MQ-13）与 fnv-1a 分区函数（MQ-16）；
//   - 发布：Publisher 统一注入 CloudEvents 头、Nats-Msg-Id 与 traceparent，支持 JetStream 同步发布、
//     异步逐条与批量发布、core 发布与原样转发、Request/Reply；
//   - 消费：Consumer 实现 app.Component，逐条或按批消费，按结果分别 Ack / Nak / DLQ + Term，
//     通过 Pause / Resume 与 Hold 暂停拉取并续期，支持派生状态缺口检查、追踪、指标与退出排空；
//   - outbox / inbox 见子包 mq/outbox 与 mq/inbox，选主见 pkg/leader。
//
// 典型用法（在 services/<svc>/server 中装配）：
//
//	conn, err := mq.Connect(ctx, cfg.NATS, mq.WithLogger(a.Logger()), mq.WithRegisterer(a.Metrics()))
//	if err != nil { return err }
//	a.OnStop("nats", conn.Close)
//	a.Health().Register(conn.Checker())
//	pub := mq.NewPublisher(conn, mq.PublisherOptions{Service: "device"})
//	cons, err := mq.NewConsumer(conn, mq.ConsumerSpec{
//	    Service: "device", Durable: "device-status",
//	    Streams: mq.EventsStreamNames(cfg.NATS.Partitions), FilterSubjects: []string{mq.EventTypeFilter("status")},
//	    Handler: statusHandler.Handle,
//	})
//	a.Add(cons)
package mq
