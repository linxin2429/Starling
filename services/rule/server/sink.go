package server

import (
	"context"
	"fmt"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/pkg/mq"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
	data "github.com/linxin2429/Starling/services/rule/internal/data/sink"
	"github.com/linxin2429/Starling/services/rule/internal/data/sink/send"
	rpc "github.com/linxin2429/Starling/services/rule/internal/service/sink"
)

func wireSink(ctx context.Context, w *wiring) error {
	routes, err := w.cfg.Sink.Registry(w.cfg.Units)
	if err != nil {
		return err
	}
	work := data.Work{DB: w.db, Registry: routes, Clock: w.app.Clock(), Metrics: w.metrics, External: w.external}
	if w.cfg.Units == "sink" {
		return wireDelivery(ctx, w, &work)
	}
	biz.Messages(w.messages)
	recorder, err := audit.NewRecorder("rule", w.outbox, audit.WithClock(w.app.Clock()))
	if err != nil {
		return fmt.Errorf("rule: 转发审计: %w", err)
	}
	store := &data.Store{
		Work: work, Catalog: w.catalog, Env: w.env, Audit: recorder, Grants: data.IAM{Leases: w.leases},
		Authority: w.workflow, Publisher: w.publisher, Repairs: w.cfg.Sink.Repairs,
	}
	if err := store.BindStreams(ctx, w.nats); err != nil {
		return fmt.Errorf("rule: 出站流身份验证: %w", err)
	}
	service := &rpc.Service{Management: store, Issuer: store, Pager: w.pager, Clock: work.Clock}
	w.authorizer, w.sinkTargets = service, store
	w.workflow.SetSink(store)
	rulev1.RegisterSinkServiceServer(w.grpc.GRPC(), service)
	background := data.NewPublisherPool(store, w.app.Logger(), w.metrics)
	w.app.Add(background)
	w.app.Health().Register(background)
	return nil
}

func wireDelivery(ctx context.Context, w *wiring, work *data.Work) error {
	group := w.cfg.Sink.Group
	if err := work.Verify(ctx, w.nats, group); err != nil {
		return fmt.Errorf("rule: 出站组启动验证: %w", err)
	}
	meter, err := egress.NewMetrics(w.app.Metrics())
	if err != nil {
		return fmt.Errorf("rule: 出站策略指标: %w", err)
	}
	adapter := &send.Adapter{
		Registry: work.Registry, Clock: work.Clock,
		Metrics: meter, Observe: w.metrics, External: w.external,
	}
	worker := &biz.Worker{
		Store: work, Permits: data.Client{Rule: w.rule}, Adapter: adapter, Registry: work.Registry,
		Clock: work.Clock, Observe: w.metrics, External: w.external,
	}
	intake := &rpc.Consumer{Registry: work.Registry, Group: group, Receiver: work, Metrics: w.metrics}
	consumer, err := mq.NewConsumer(w.nats, intake.Spec())
	if err != nil {
		return fmt.Errorf("rule: 出站组消息接管: %w", err)
	}
	background := data.NewDeliveryPool(worker, w.app.Logger(), consumer.Ready())
	w.app.Add(consumer, background)
	w.app.Health().Register(background)
	return nil
}
