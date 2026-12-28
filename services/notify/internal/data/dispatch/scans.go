package dispatch

import (
	"context"
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
)

const snapshotInterval = 15 * time.Second

type scans struct {
	due, pickup, snapshot *audit.Round
}

func (s *Store) initScans(instance string) error {
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "notify", Clock: s.clk, IDs: s.ids})
	rec, err := audit.NewRecorder("notify", writer, audit.WithClock(s.clk))
	if err != nil {
		return err
	}
	o := audit.RoundOptions{
		App: s.db, Recorder: rec, Instance: instance, Scope: "dispatch_due", Period: snapshotInterval,
		Clock: s.clk, IDs: s.ids,
	}
	if s.scans.due, err = audit.NewRound(o); err != nil {
		return err
	}
	o.Scope = "dispatch_pickup"
	if s.scans.pickup, err = audit.NewRound(o); err != nil {
		return err
	}
	o.Scope, o.Period = "dispatch_snapshot", 0
	s.scans.snapshot, err = audit.NewRound(o)
	return err
}

// CloseScans 在应用数据库池关闭之前，使用停机上下文结算本副本的派发扫描。
func (s *Store) CloseScans(ctx context.Context) error {
	return errors.Join(s.scans.due.Close(ctx), s.scans.pickup.Close(ctx), s.scans.snapshot.Close(ctx))
}
