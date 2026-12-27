//go:build e2e

package push

import (
	"context"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sync/errgroup"
)

func (l *experiment) measure(ctx context.Context, start, end time.Time) error {
	l.index.start()
	if l.mode == "connector" {
		l.timing.status.start()
	}
	l.measuring.Store(true)
	defer l.measuring.Store(false)
	group, work := errgroup.WithContext(ctx)
	group.Go(func() error { return l.inject(work, start) })
	group.Go(func() error {
		expire := l.clk.NewTicker(2 * time.Second)
		defer expire.Stop()
		window := l.clk.NewTimer(l.clk.Until(end))
		defer window.Stop()
		for {
			select {
			case <-work.Done():
				return context.Cause(work)
			case now := <-expire.C():
				l.index.expire(now)
			case <-window.C():
				return nil
			}
		}
	})
	return group.Wait()
}

func (l *experiment) evaluate(ctx context.Context, start, end time.Time) error {
	samples, missing, p99, err := l.index.finish()
	if err != nil {
		return err
	}
	r := &l.result
	r.Samples, r.Missing = samples, missing
	r.EndToEndMS = float64(p99) / float64(time.Millisecond)
	if err := l.prom.measure(ctx, start, end, r); err != nil {
		return err
	}
	if err := l.collect(end); err != nil {
		return err
	}
	if err := l.checkSessions(); err != nil {
		return err
	}
	switch l.mode {
	case "connector":
		if err := l.timing.status.check(); err != nil {
			return err
		}
	case "nats":
		n, err := l.prom(ctx, `sum(max_over_time(ALERTS{alertname="IotPushRevocationMissed",alertstate="firing"}[30m])) or vector(0)`, end)
		if err != nil {
			return err
		}
		if n < 1 {
			return errors.New("NATS 重启后未触发 IotPushRevocationMissed")
		}
	case "slow":
		control, err := controlReport(l.dir)
		if err != nil {
			return err
		}
		return r.accept(control)
	}
	return r.accept(nil)
}

func (l *experiment) collect(end time.Time) error {
	for _, p := range l.pages {
		c := l.conns[p.index].snapshot()
		r := &l.result
		r.BaselineErrors += c.baselineErrors
		r.MaxReconnectMS = max(r.MaxReconnectMS, c.maxReconnect.Milliseconds())
		r.Property += c.updates
		r.Status += c.status
		r.Command += c.commands
		if c.active && !c.reconnected.IsZero() {
			r.Restored++
		}
		if p.pace == limited && (c.slow || c.loss) {
			r.SlowNotices++
		}
		if err := l.checkPage(p, c, end); err != nil {
			return fmt.Errorf("连接 %d: %w", p.index, err)
		}
	}
	return nil
}

func (l *experiment) checkPage(p page, c counts, end time.Time) error {
	if p.pace != normal {
		if c.interruptions == 0 && !c.slow && !c.loss {
			return errors.New("慢读连接没有收到丢弃提示，也没有断开")
		}
		return nil
	}
	if l.mode == "revoke" && p.revoked() {
		return nil
	}
	if !c.active || c.updates == 0 {
		return errors.New("订阅中断或没有收到属性更新")
	}
	switch l.mode {
	case "device":
		if !c.suspended || end.Sub(c.restored) > time.Minute {
			return errors.New("设备可见性失效后没有暂停，或恢复后未继续推送")
		}
	case "nats":
		if !c.loss || end.Sub(c.restored) > time.Minute {
			return errors.New("NATS 重启没有丢失通知，或没有恢复推送")
		}
	case "baseline", "single", "control", "slow", "adapter":
		if c.interruptions > 0 || c.loss {
			return errors.New("正常连接出现丢失通知或重连")
		}
	case "overload":
		if p.tenant == second && (c.loss || c.interruptions > 0) {
			return errors.New("未过载租户的投递受到影响")
		}
	}
	return nil
}

func (l *experiment) checkSessions() error {
	for _, sessions := range l.logins {
		for _, session := range sessions {
			n := session.refreshes.Load()
			if session.lateRefresh.Load() {
				return errors.New("客户端在会话吊销后仍调用刷新接口")
			}
			if !session.forbidden.Load() && n == 0 {
				return errors.New("存活的登录会话未经令牌刷新")
			}
			l.result.Refreshes += n
		}
	}
	return nil
}
