package server

import (
	"fmt"

	"github.com/dengxinlin/iot-platform/pkg/app"
	"github.com/dengxinlin/iot-platform/pkg/audit"
	"github.com/dengxinlin/iot-platform/pkg/mq"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/service"
)

// auditConsumerDurable 是审计落库消费者的 durable 名（死信主题 dlq.iam.iam-audit）。
const auditConsumerDurable = "iam-audit"

// newAuditConsumer 构造 iam-audit 消费者组件（durable iam-audit，stream AUDIT，参数取 audit.consumer）：所有副本共同消费，
// 不需要 leader；落库以主键幂等，不使用 inbox（ADR-0028）。
func newAuditConsumer(w *wireCtx) (app.Component, error) {
	cfg := w.cfg.Audit
	ingest := biz.NewAuditIngest(w.tx, data.NewAuditLogWriter(w.data), w.infra.metrics, w.clock, audit.MirrorID,
		biz.AuditIngestConfig{MaxAge: cfg.MaxAge, MaxFutureSkew: cfg.MaxFutureSkew})
	cc := cfg.Consumer
	c, err := mq.NewConsumer(w.infra.nats, mq.ConsumerSpec{
		Service: data.ServiceName, Durable: auditConsumerDurable, Streams: []string{mq.StreamAudit},
		AckWait: cc.AckWait, HandlerTimeout: cc.HandleTimeout, MaxDeliver: cc.MaxDeliver,
		MaxAckPending: cc.MaxAckPending, BatchSize: cc.BatchSize, Concurrency: cc.Concurrency,
		Handler: service.NewAuditConsumer(ingest).Handle,
	})
	if err != nil {
		return nil, fmt.Errorf("iam: 创建 iam-audit 消费者: %w", err)
	}
	return c, nil
}
