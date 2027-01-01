package workflow

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/rule/conf"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

// Queue 以租户为界发现已到期的意图和对账工作。跨租户只列允许访问的租户编号。
type Queue interface {
	Tenants(ctx context.Context, after string, limit int) ([]string, error)
	Pending(ctx context.Context, tenant string) ([]string, error)
	Claim(ctx context.Context, tenant, class string, limit int) ([]wf.Action, error)
	Inspect(ctx context.Context, tenant string, at time.Time) error
	CleanArchive(ctx context.Context, tenant string) error
}

// Workers 分离命令、脚本、其他副作用与结果对账。先获得本地额度再申请持久租约。
type Workers struct {
	Engine *wf.Engine
	Queue  Queue
	Clock  clock.Clock
	Logger *slog.Logger
	Config conf.Workflow
}

type batchJob struct {
	free    int
	active  map[string]bool
	actions bool
	sync.Mutex
}

func (j *batchJob) reserve(tenant string) int {
	j.Lock()
	defer j.Unlock()
	if j.free == 0 || j.active[tenant] {
		return 0
	}
	n := 1
	if j.actions {
		n = min(j.free, 8)
	}
	j.free -= n
	if j.active == nil {
		j.active = make(map[string]bool)
	}
	j.active[tenant] = true
	return n
}

func (j *batchJob) release(tenant string, n int) {
	j.Lock()
	defer j.Unlock()
	j.free += n
	delete(j.active, tenant)
}

func (w *Workers) pools() map[string]*batchJob {
	archive := &batchJob{free: 4}
	return map[string]*batchJob{
		"ACTION":  {free: w.Config.Actions, actions: true},
		"SCRIPT":  {free: w.Config.Scripts, actions: true},
		"RECEIPT": {free: w.Config.Receipts, actions: true},
		"COMMAND": {free: w.Config.Commands, actions: true},
		wf.Cancel: {free: w.Config.Schedulers}, wf.Register: {free: w.Config.Schedulers},
		wf.Lookup: {free: w.Config.Schedulers}, wf.Settle: {free: w.Config.Schedulers},
		wf.Activate: {free: w.Config.Schedulers},
		"CRON":      {free: 2}, "OCCURRENCE": {free: 4}, "CHANGE": {free: 2}, "ALARM_CHECK": {free: 2},
		"ARCHIVE": archive, "RECHECK": archive, "CLEAN_ARCHIVE": {free: 1}, "REPLAY": {free: 1}, "INSPECT": {free: 1},
	}
}

// Name 用于识别运行和停机时的后台组件。
func (w *Workers) Name() string { return "rule-workflow" }

// Run 在进程退出前收齐所有已启动的作业，跨进程以 PG 的跳锁和租约互斥。
func (w *Workers) Run(ctx context.Context) error {
	jobs := w.pools()
	group, inner := errgroup.WithContext(ctx)
	ticker := w.Clock.NewTicker(w.Config.PollInterval)
	defer ticker.Stop()
	var cursor string
	var offset int
	for ctx.Err() == nil {
		tenants, err := w.Queue.Tenants(ctx, cursor, 128)
		if err != nil {
			w.failed(ctx, "TENANTS", err)
		} else {
			cursor = ""
			if len(tenants) == 128 {
				cursor = tenants[len(tenants)-1]
			}
			for i := range tenants {
				tenant := tenants[(offset+i)%len(tenants)]
				w.launch(inner, group, jobs, tenant)
			}
			offset++
		}
		select {
		case <-ctx.Done():
			return group.Wait()
		case <-ticker.C():
		}
	}
	return group.Wait()
}

func (w *Workers) launch(ctx context.Context, g *errgroup.Group, jobs map[string]*batchJob, tenant string) {
	keys, err := w.Queue.Pending(ctx, tenant)
	if err != nil {
		w.failed(ctx, "PENDING", err)
		return
	}
	for _, key := range keys {
		pool := jobs[key]
		if pool == nil {
			continue
		}
		n := pool.reserve(tenant)
		if n == 0 {
			continue
		}
		g.Go(func() error {
			defer pool.release(tenant, n)
			jobCtx, cancel := context.WithTimeout(ctx, 40*time.Second)
			defer cancel()
			if jobErr := w.execute(jobCtx, tenant, key, n); jobErr != nil {
				w.failed(ctx, key, jobErr)
			}
			return nil
		})
	}
}

func (w *Workers) failed(ctx context.Context, key string, err error) {
	if ctx.Err() != nil {
		return
	}
	w.Engine.Metrics.Blocked(ctx, observe.WorkerRetry)
	w.Logger.WarnContext(ctx, "规则作业将按原检查点重试", "queue", key, "reason", errorx.ReasonOf(err))
}

func (w *Workers) execute(ctx context.Context, tenant, key string, slots int) error {
	var err error
	switch key {
	case "RECEIPT", "ACTION", "COMMAND", "SCRIPT":
		return w.actions(ctx, tenant, key, slots)
	case wf.Cancel, wf.Register:
		_, err = w.Engine.TickTimers(ctx, tenant, key, 128)
	case wf.Activate, wf.Lookup, wf.Settle:
		_, err = w.Engine.TickTimers(ctx, tenant, key, 8)
	case "CRON":
		_, err = w.Engine.TickCron(ctx, tenant)
	case "OCCURRENCE":
		_, err = w.Engine.TickOccurrence(ctx, tenant)
	case "CHANGE":
		for range 64 {
			var more bool
			more, err = w.Engine.TickChange(ctx, tenant)
			if err != nil || !more {
				break
			}
		}
	case "ALARM_CHECK":
		_, err = w.Engine.TickAlarmCheck(ctx, tenant)
	case "ARCHIVE", "RECHECK":
		_, err = w.Engine.TickArchive(ctx, tenant, key == "ARCHIVE")
	case "REPLAY":
		_, err = w.Engine.TickReplay(ctx, tenant)
	case "CLEAN_ARCHIVE":
		err = w.Queue.CleanArchive(ctx, tenant)
	case "INSPECT":
		err = w.Queue.Inspect(ctx, tenant, w.Clock.Now())
	}
	return err
}

func (w *Workers) actions(ctx context.Context, tenant, key string, slots int) error {
	actions, err := w.Queue.Claim(ctx, tenant, key, slots)
	if err != nil {
		return err
	}
	if key == "SCRIPT" {
		return w.Engine.DeliverScripts(ctx, actions)
	}
	var g errgroup.Group
	for i := range actions {
		g.Go(func() error { return w.Engine.Deliver(ctx, actions[i]) })
	}
	return g.Wait()
}
