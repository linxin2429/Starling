package server

import (
	"context"
	"errors"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq"
)

// inputs 在数据库整体故障时保留在途消息并续期，恢复后由原处理者继续接管。
type inputs struct {
	clock     clock.Clock
	database  interface{ Ping(context.Context) error }
	consumers []*mq.Consumer
	mu        sync.Mutex
	paused    bool
}

func newInputs(conn *mq.Conn, database interface{ Ping(context.Context) error }, specs []mq.ConsumerSpec,
	clk clock.Clock,
) (*inputs, error) {
	group := &inputs{clock: clk, database: database}
	for i := range specs {
		spec := &specs[i]
		spec.Handler = group.guard(spec.Handler)
		c, err := mq.NewConsumer(conn, *spec)
		if err != nil {
			return nil, err
		}
		group.consumers = append(group.consumers, c)
	}
	return group, nil
}

func (*inputs) Name() string { return "notify.inputs" }

func (g *inputs) Check(context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.paused {
		return errors.New("通知接管已暂停")
	}
	for _, c := range g.consumers {
		select {
		case <-c.Ready():
		default:
			return errors.New("通知持久消费者尚未就绪")
		}
	}
	return nil
}

func (g *inputs) guard(handle mq.Handler) mq.Handler {
	return func(ctx context.Context, d *mq.Delivery) error {
		ctx, span := start(ctx, "notify.Accept")
		defer span.End()
		err := handle(ctx, d)
		if err == nil || errors.Is(err, mq.ErrSkip) {
			return err
		}
		failure(span, err)
		if mq.IsPermanent(err) || errorx.CodeOf(err) != errorx.CodeUnavailable {
			return err
		}
		if g.healthy(ctx) {
			return err
		}
		g.mu.Lock()
		defer g.mu.Unlock()
		if !g.paused {
			g.paused = true
			for _, consumer := range g.consumers {
				consumer.Pause()
			}
		}
		return mq.Hold(err)
	}
}

func (g *inputs) healthy(ctx context.Context) bool {
	probe, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return g.database.Ping(probe) == nil
}

func (g *inputs) resume(ctx context.Context) {
	g.mu.Lock()
	paused := g.paused
	g.mu.Unlock()
	if !paused || !g.healthy(ctx) {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, consumer := range g.consumers {
		consumer.Resume()
	}
	g.paused = false
}

func (g *inputs) Run(ctx context.Context) error {
	group, ctx := errgroup.WithContext(ctx)
	for _, consumer := range g.consumers {
		group.Go(func() error { return consumer.Run(ctx) })
	}
	group.Go(func() error {
		ticker := g.clock.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C():
				g.resume(ctx)
			}
		}
	})
	return group.Wait()
}
