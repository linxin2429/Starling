package server

import (
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/product/internal/data"
)

// components 汇总 T1 自有的后台组件（设计第 4 节）：outbox relay（leader outbox.product，发布 dom.product.* 与
// audit.product.*）；iam 权限变更广播的 core 订阅（每个副本，不装配部门展开器：产品不受部门数据范围约束，D15）。
// 各子领域的组件由钩子返回，在 Register 中一并加入。
func components(w *wireCtx) ([]app.Component, error) {
	ctx, a, cfg, in := w.ctx, w.app, w.cfg, w.infra
	outboxElector, err := in.elector(ctx, a, cfg.Leader, "outbox."+data.ServiceName)
	if err != nil {
		return nil, err
	}
	pub := mq.NewPublisher(in.nats, mq.PublisherOptions{Service: data.ServiceName})
	relay, err := outbox.NewRelay(in.db.Gorm(), pub, outboxElector, data.ServiceName, cfg.Outbox,
		outbox.WithClock(a.Clock()), outbox.WithLogger(a.Logger()), outbox.WithMetrics(in.nats.Metrics()))
	if err != nil {
		return nil, err
	}
	broadcast, err := iamclient.NewBroadcast(in.nats, a.Logger(), []iamclient.Handler{
		iamclient.NewPermissionHandler(w.authorizer, nil, cfg.Broadcast.MaxVersionJump),
	}, iamclient.WithRegisterer(a.Metrics()))
	if err != nil {
		return nil, err
	}
	return []app.Component{relay, broadcast}, nil
}
