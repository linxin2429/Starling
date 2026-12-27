package server

import (
	"fmt"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/service"
)

// auditConsumerDurable 是审计落库消费者的 durable 名（死信主题 dlq.iam.iam-audit）。
const auditConsumerDurable = "iam-audit"

// auditMaxWait 是凑批的时长上限；一次交付的条数上限取 audit.consumer.batch_size。
const auditMaxWait = 100 * time.Millisecond

// newAuditConsumer 构造 iam-audit 消费者组件（durable iam-audit，stream AUDIT，参数取 audit.consumer）：所有副本共同消费，
// 不需要 leader；按批交付、按租户成批落库，以主键幂等，不使用 inbox（ADR-0028）。
func newAuditConsumer(w *wireCtx) (app.Component, error) {
	cfg := w.cfg.Audit
	ingest := biz.NewAuditIngest(w.tx, data.NewAuditLogWriter(w.data), w.infra.metrics, w.clock, audit.MirrorID,
		biz.AuditIngestConfig{MaxAge: cfg.MaxAge, MaxFutureSkew: cfg.MaxFutureSkew})
	cc := cfg.Consumer
	c, err := mq.NewConsumer(w.infra.nats, mq.ConsumerSpec{
		Service: data.ServiceName, Durable: auditConsumerDurable, Streams: []string{mq.StreamAudit},
		AckWait: cc.AckWait, HandlerTimeout: cc.HandleTimeout, MaxDeliver: cc.MaxDeliver,
		MaxAckPending: cc.MaxAckPending, BatchSize: cc.BatchSize, Concurrency: cc.Concurrency,
		MaxBatch: cc.BatchSize, MaxWait: auditMaxWait, BatchHandler: service.NewAuditConsumer(ingest).HandleBatch,
	})
	if err != nil {
		return nil, fmt.Errorf("iam: 创建 iam-audit 消费者: %w", err)
	}
	return c, nil
}
