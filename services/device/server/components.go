package server

import (
	"fmt"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/device/internal/data"
)

// components 汇总 T1 自有的共享后台组件（设计第 4、19 节「组件的接缝」）：启动时校验 stream；outbox relay（leader
// outbox.device，发布 dom.device.*、audit.device.*、task.device.*，优先发布 access_revoked）；iam 权限变更广播的 core 订阅
// （每个副本，装配部门展开器，D18）；产品配置缓存的后台复核与 dom.product.product.changed 广播（ADR-0033）。
// 消费者、任务执行者与任务清理组件由所属任务的钩子返回（T3、T5），在 Register 中一并加入。
func components(w *wireCtx) ([]app.Component, error) {
	a, cfg, in := w.app, w.cfg, w.infra
	if err := mq.VerifyStreams(w.ctx, in.nats.JetStream(), requiredStreams(cfg.Partitions())...); err != nil {
		return nil, fmt.Errorf("device: DOMAIN / AUDIT / DLQ / TASKS / EVENTS / UPLINK 须由部署流程预先创建（MQ-11）: %w", err)
	}
	outboxElector, err := w.elector("outbox." + data.ServiceName)
	if err != nil {
		return nil, err
	}
	relay, err := outbox.NewRelay(in.db.Gorm(), w.publisher, outboxElector, data.ServiceName, cfg.Outbox,
		outbox.WithClock(a.Clock()), outbox.WithLogger(a.Logger()), outbox.WithMetrics(in.nats.Metrics()))
	if err != nil {
		return nil, err
	}
	permissions, err := iamclient.NewBroadcast(in.nats, a.Logger(), []iamclient.Handler{
		iamclient.NewPermissionHandler(w.authorizer, in.expander, cfg.Broadcast.MaxVersionJump),
		w.quotas,
	}, iamclient.WithRegisterer(a.Metrics()))
	if err != nil {
		return nil, err
	}
	products, err := productclient.NewBroadcast(in.nats, a.Logger(), in.products,
		productclient.WithRegisterer(a.Metrics()))
	if err != nil {
		return nil, err
	}
	return []app.Component{relay, permissions, in.products, products}, nil
}

// requiredStreams 是 device 启动时校验的 stream（第 10 节）：DOMAIN（领域事件与产品删除）、AUDIT、DLQ（消费者死信）、
// TASKS（任务步骤）、EVENTS_0..P-1（状态事件）与 UPLINK_0..P-1（模拟上行）。
func requiredStreams(partitions int) []jetstream.StreamConfig {
	o := mq.StreamOptions{}
	out := make([]jetstream.StreamConfig, 0, 4+2*partitions)
	out = append(out, mq.DomainStream(o), mq.AuditStream(o), mq.DLQStream(o), mq.TasksStream(o))
	for p := range partitions {
		out = append(out, mq.EventsStream(p, o), mq.UplinkStream(p, o))
	}
	return out
}
