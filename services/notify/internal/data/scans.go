package data

import (
	"context"
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/audit"
)

// 三个入口各自记账。解析轮询和派发快照采用相同周期，巡检和按批统计分别逐次结算。
type scans struct {
	work, orphans, metrics *audit.Round
}

func (s *Store) initScans(instance string) error {
	if s.platform == nil {
		// 修复命令仅按审核通过的租户恢复原意图，不打开平台连接。
		return nil
	}
	o := audit.RoundOptions{
		App: s.pool, Recorder: s.auditor, Instance: instance,
		Scope: "due_work", Period: 15 * time.Second, Clock: s.clock, IDs: s.ids,
	}
	var err error
	if s.scans.work, err = audit.NewRound(o); err != nil {
		return err
	}
	o.Scope, o.Period = "due_orphans", 0
	if s.scans.orphans, err = audit.NewRound(o); err != nil {
		return err
	}
	o.Scope = "due_metrics"
	s.scans.metrics, err = audit.NewRound(o)
	return err
}

// CloseScans 在组件退出后、关闭数据库之前结算所有已开始的跨租户轮次。
func (s *Store) CloseScans(ctx context.Context) error {
	if s.platform == nil {
		return nil
	}
	return errors.Join(s.scans.work.Close(ctx), s.scans.orphans.Close(ctx), s.scans.metrics.Close(ctx))
}
