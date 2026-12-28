package data

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/scheduler/conf"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

// LeasePool 在每次参与竞争时创建新的选举器，共用已有的 NATS 连接和租约指标。
type LeasePool struct {
	Instance      string
	Clock         clock.Clock
	Logger        *slog.Logger
	Config        leader.Config
	Metrics       *leader.Metrics
	Monitor       *Metrics
	Bucket        jetstream.KeyValue
	Conn          *mq.Conn
	Publisher     *mq.Publisher
	Outbox        outbox.RelayConfig
	App, Platform *db.DB
}

func leaseKey(shard int) string { return fmt.Sprintf("shard-%02d.scheduler", shard) }

// Check 在同一秒的预算内检查本副本是否具备跨租户投递能力。分片尚未被持有也是正常状态。
func (p *LeasePool) Check(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return p.checkClock(ctx) })
	g.Go(func() error { return p.Platform.Ping(ctx) })
	g.Go(func() error {
		if _, err := p.Bucket.Get(ctx, leaseKey(0)); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return fmt.Errorf("scheduler: 读取分片租约: %w", err)
		}
		return nil
	})
	return g.Wait()
}

func (p *LeasePool) elector(ctx context.Context, key string) (*leader.Elector, error) {
	return leader.New(ctx, p.Conn.JetStream(), p.Config, key, p.Instance,
		leader.WithLogger(p.Logger), leader.WithClock(p.Clock), leader.WithMetrics(p.Metrics))
}

// Run 竞争发件箱租约。连续无法投递且有健康同伴时，分片管理器同时取消这个任务。
func (p *LeasePool) Run(ctx context.Context) error {
	e, err := p.elector(ctx, "outbox.scheduler")
	if err != nil {
		return fmt.Errorf("scheduler: 发件箱选举器: %w", err)
	}
	relay, err := outbox.NewRelay(p.App.Gorm(), p.Publisher, e, conf.Name, p.Outbox,
		outbox.WithLogger(p.Logger), outbox.WithClock(p.Clock), outbox.WithMetrics(p.Conn.Metrics()))
	if err != nil {
		return fmt.Errorf("scheduler: 创建发件箱任务: %w", err)
	}
	return relay.Run(ctx)
}

// Contend 取得租约后读取初始 revision 作为任期审计标识。短暂读失败不能主动放弃有效租约。
func (p *LeasePool) Contend(ctx context.Context, shard int, term func(context.Context, biz.Lease)) error {
	e, err := p.elector(ctx, leaseKey(shard))
	if err != nil {
		return fmt.Errorf("scheduler: 分片选举器: %w", err)
	}
	return e.Run(ctx, func(ctx context.Context) error {
		for ctx.Err() == nil {
			token, err := e.FencingToken(ctx)
			if err == nil {
				term(ctx, &lease{elector: e, revision: token})
				return nil
			}
			timer := p.Clock.NewTimer(200 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C():
			}
		}
		return nil
	})
}

type lease struct {
	elector  *leader.Elector
	revision uint64
}

func (l *lease) Revision() uint64 { return l.revision }

func (l *lease) Verify(ctx context.Context) error {
	_, err := l.elector.FencingToken(ctx)
	return err
}

// 在应用池上查询主库时刻同时完成连接探测，以请求往返中点消除网络延迟的一阶影响。
func (p *LeasePool) checkClock(ctx context.Context) error {
	start := p.Clock.Now()
	var reference time.Time
	if err := p.App.Gorm().WithContext(ctx).Raw("SELECT clock_timestamp()").Scan(&reference).Error; err != nil {
		return db.MapError(err)
	}
	skew := reference.Sub(start.Add(p.Clock.Now().Sub(start) / 2)).Abs()
	p.Monitor.cron.skew.Set(skew.Seconds())
	if skew > biz.MaxClockSkew {
		return biz.ErrClockSkew
	}
	return nil
}
