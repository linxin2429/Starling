package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/linxin2429/Starling/pkg/downlink"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/service"
)

func (*node) Name() string { return "connector-node" }

func (n *node) check(context.Context) error {
	switch {
	case !n.ready.Load() || n.hub.Draining():
		return errors.New("设备端口尚未启动或正在摘流")
	case !n.hub.ValidLease():
		return errors.New("节点租约失效")
	default:
		return nil
	}
}

type lifecycle struct {
	*node
	failed   chan error
	cleanups []func(context.Context) error
}

func (n *node) Run(ctx context.Context) error {
	l := &lifecycle{node: n, failed: make(chan error, 1)}
	err := l.start(ctx)
	var stay bool
	if err == nil {
		stay, err = l.monitor(ctx)
	} else if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		err = nil
	}
	err = errors.Join(err, l.shutdown(ctx))
	if err == nil && stay {
		<-ctx.Done()
	}
	return err
}

var errReaped = errors.New("当前节点已被回收，或租约丢失时距上次签发已满 12 小时")

// 清理按启动的逆序进行。任一子任务异常退出只触发摘流，不直接取消续约等其余任务。
// 否则在长时间摘流过程中仍存活的设备可能被回收。
func (l *lifecycle) shutdown(ctx context.Context) error {
	l.ready.Store(false)
	l.app.Health().SetReady(false)
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), l.cfg.App.Shutdown.Timeout-10*time.Second)
	defer cancel()
	l.listeners.StopAccepting()
	err := l.hub.Drain(shutdown)
	for _, stop := range slices.Backward(l.cleanups) {
		err = errors.Join(err, stop(shutdown))
	}
	l.hub.Tasks.Stop()
	if l.reaped.Load() {
		return errors.Join(err, errReaped)
	}
	if err == nil && l.hub.ValidLease() {
		err = l.in.registry.Retire(shutdown, l.in.id)
	}
	return err
}

func (l *lifecycle) monitor(ctx context.Context) (bool, error) {
	select {
	case <-ctx.Done():
		return false, nil
	case err := <-l.failed:
		return false, err
	case <-l.drain:
		l.ready.Store(false)
		l.app.Health().SetReady(false)
	}
	delay := l.app.Clock().NewTimer(l.cfg.App.Shutdown.DrainDelay)
	defer delay.Stop()
	select {
	case <-ctx.Done():
		return false, nil
	case err := <-l.failed:
		return false, err
	case <-delay.C():
		return true, nil
	}
}

func (l *lifecycle) launch(ctx context.Context, name string, run func(context.Context) error) {
	child, cancel := context.WithCancel(context.WithoutCancel(ctx))
	var done sync.WaitGroup
	done.Go(func() {
		err := run(child)
		if child.Err() != nil {
			return
		}
		if err == nil {
			err = errors.New("组件提前退出")
		}
		select {
		case l.failed <- fmt.Errorf("connector: %s: %w", name, err):
		default:
		}
	})
	l.cleanups = append(l.cleanups, func(context.Context) error { cancel(); done.Wait(); return nil })
}

func (l *lifecycle) wait(ctx context.Context, ready <-chan struct{}) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-l.failed:
		return err
	case <-ready:
		return nil
	}
}

func (l *lifecycle) start(ctx context.Context) error {
	started := l.app.Clock().Now()
	if err := l.renew(ctx, started); err != nil {
		return err
	}
	l.launch(ctx, "lease", func(ctx context.Context) error { return l.maintain(ctx, started) })
	if err := l.in.registry.LoadGenerations(ctx); err != nil {
		return err
	}
	l.launch(ctx, "reaper", l.reaper.Run)
	l.launch(ctx, "security-windows", l.security.Run)
	l.launch(ctx, l.in.products.Name(), l.in.products.Run)
	l.launch(ctx, l.devices.Name(), l.devices.Run)
	for _, sub := range l.broadcasts {
		l.launch(ctx, sub.Name(), sub.Run)
		if err := l.wait(ctx, sub.Ready()); err != nil {
			return err
		}
	}
	if err := l.consume(ctx); err != nil {
		return err
	}
	l.launch(ctx, "blocklist", func(ctx context.Context) error { return l.hub.Gate.Run(ctx, l.hub.Blocked) })
	l.launch(ctx, "credential-reviews", l.hub.RunReviews)
	l.launch(ctx, "certificate-reviews", func(ctx context.Context) error {
		return l.certificates.Run(ctx, l.hub.Certificates, l.hub.RevokeReviewedCertificate)
	})
	l.launch(ctx, "reconcile", l.hub.RunReconcile)
	if l.framing != nil {
		l.framing.Refresh(ctx)
		l.launch(ctx, "telemetry-switch", l.framing.Run)
	}
	return l.listen(ctx)
}

func (l *lifecycle) listen(ctx context.Context) error {
	if err := l.engine.Start(); err != nil {
		return err
	}
	l.cleanups = append(l.cleanups, func(context.Context) error { return l.engine.Close() })
	ready := make(chan struct{})
	l.launch(ctx, "mqtt", func(ctx context.Context) error {
		return l.listeners.Run(ctx, func() { close(ready) })
	})
	if err := l.wait(ctx, ready); err != nil {
		return err
	}
	l.ready.Store(true)
	l.app.Logger().InfoContext(ctx, "设备接入已就绪", "node", l.in.id)
	return nil
}

func (l *lifecycle) consume(ctx context.Context) error {
	confirm := l.in.bus.SubscriptionBarrier()
	if err := l.control.Subscribe(ctx, l.hub); err != nil {
		return err
	}
	l.cleanups = append(l.cleanups, l.control.Drain)
	if err := l.subscribeDownlink(ctx); err != nil {
		return err
	}
	if err := confirm(ctx); err != nil {
		return err
	}
	l.launch(ctx, l.tenants.Name(), l.tenants.Run)
	d, err := l.control.NewDomain(l.tenants, l.in.registry)
	if err != nil {
		return err
	}
	l.launch(ctx, "domain", d.Run)
	return l.wait(ctx, d.Ready())
}

func (l *lifecycle) subscribeDownlink(ctx context.Context) error {
	c, in := l.cfg.Downlink, l.in
	handler := service.NewDownlink(l.hub, l.engine, l.app.Clock(), in.metrics, in.log)
	sub, err := downlink.Serve(ctx, in.bus, in.id, handler, downlink.ServeOptions{
		Workers: c.Workers, BroadcastWorkers: c.BroadcastWorkers, Registerer: l.app.Metrics(),
		OnRejected: func() { in.metrics.Downlink.WithLabelValues(biz.DeliveryError).Inc() },
	})
	if err != nil {
		return err
	}
	l.cleanups = append(l.cleanups, sub.Drain)
	return nil
}

// 续约成功的参考时刻必须早于命令发送，禁止使用回复到达时刻延长租约。
func (n *node) renew(ctx context.Context, started time.Time) error {
	in := n.in
	now := n.app.Clock().Now()
	issued, err := in.registry.Renew(ctx, in.id, started, n.issued, n.cfg.Node.LeaseTTL)
	if issued > 0 {
		n.issued = issued
	}
	if err != nil {
		return err
	}
	if issued == 0 {
		n.reaped.Store(true)
		n.hub.Reaped()
		return errReaped
	}
	n.hub.Renewed(now)
	nodes, err := in.registry.Nodes(ctx)
	if err != nil {
		in.log.Failure(ctx, "lease_index", err)
	} else {
		n.hub.Events.SetNodes(len(nodes))
	}
	return nil
}

func (n *node) maintain(ctx context.Context, started time.Time) error {
	clk := n.app.Clock()
	leases := clk.NewTicker(n.cfg.Node.RenewInterval)
	defer leases.Stop()
	partitions := clk.NewTicker(time.Second)
	defer partitions.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-partitions.C():
			n.parts.Tick()
		case <-leases.C():
			err := n.renew(ctx, started)
			if errors.Is(err, errReaped) {
				return err
			}
			if err != nil && ctx.Err() == nil {
				n.in.log.Failure(ctx, "lease_renew", err)
			}
		}
	}
}
