package workflow

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

const (
	registerInterval = 5 * time.Second
	upkeepInterval   = time.Minute
	upkeepBudget     = 30 * time.Second
)

// FrameStore 登记遥测日志来源并维护读者状态。
type FrameStore interface {
	// RegisterLog 在名单包含规则读者后登记全部分区，返回是否已登记。
	RegisterLog(ctx context.Context) (bool, error)
	// InspectLog 核对一个分区的日志身份与进度。
	InspectLog(ctx context.Context, partition int) error
	// SweepLog 删除长期离线的副本登记。
	SweepLog(ctx context.Context) error
}

// FrameReader 是持有分区并读取日志的组件。
type FrameReader interface {
	Run(ctx context.Context) error
	Ready() <-chan struct{}
}

// FrameLog 等待来源登记，之后运行读者并定期维护。登记由运维在全部服务升级后发起，
// 在此之前只等待，不影响现有链路，也不使就绪检查失败。
type FrameLog struct {
	Store      FrameStore
	Reader     FrameReader
	Partitions int
	Clock      clock.Clock
	Logger     *slog.Logger
	Metrics    *observe.Metrics

	registered atomic.Bool
}

// Name 返回组件名。
func (*FrameLog) Name() string { return "rule-telemetry" }

// Check 在登记之后要求读者完成首次认领，否则缺少授权或数据库故障只会表现为没有进展。
func (l *FrameLog) Check(context.Context) error {
	if !l.registered.Load() {
		return nil
	}
	select {
	case <-l.Reader.Ready():
		return nil
	default:
		return errors.New("rule: 遥测日志已登记，读者尚未就绪")
	}
}

// Run 运行到 ctx 取消。
func (l *FrameLog) Run(ctx context.Context) error {
	if !until(ctx, l.Clock, l.Store.RegisterLog, func(err error) {
		l.Metrics.Blocked(ctx, observe.SourceCheck)
		l.Logger.ErrorContext(ctx, "登记遥测日志来源失败，稍后重试", log.Err(err))
	}) {
		return nil
	}
	l.registered.Store(true)
	group, inner := errgroup.WithContext(ctx)
	group.Go(func() error { return l.Reader.Run(inner) })
	group.Go(func() error { l.upkeep(inner); return nil })
	return group.Wait()
}

// until 每隔 registerInterval 调用一次 step，完成后返回 true，ctx 取消后返回 false。
func until(
	ctx context.Context, clk clock.Clock, step func(context.Context) (bool, error), report func(error),
) bool {
	tick := clk.NewTicker(registerInterval)
	defer tick.Stop()
	for {
		call, cancel := context.WithTimeout(ctx, upkeepBudget)
		done, err := step(call)
		cancel()
		if done {
			return true
		}
		if err != nil && ctx.Err() == nil {
			report(err)
		}
		select {
		case <-ctx.Done():
			return false
		case <-tick.C():
		}
	}
}

func (l *FrameLog) upkeep(ctx context.Context) {
	tick := l.Clock.NewTicker(upkeepInterval)
	defer tick.Stop()
	for {
		l.inspect(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick.C():
		}
	}
}

func (l *FrameLog) inspect(ctx context.Context) {
	call, cancel := context.WithTimeout(ctx, upkeepBudget)
	defer cancel()
	for p := range l.Partitions {
		if err := l.Store.InspectLog(call, p); err != nil {
			l.failure(ctx, observe.SourceCheck, err)
		}
	}
	if err := l.Store.SweepLog(call); err != nil {
		l.failure(ctx, observe.SourceWrite, err)
	}
}

func (l *FrameLog) failure(ctx context.Context, reason observe.Reason, err error) {
	if ctx.Err() != nil {
		return
	}
	l.Metrics.Blocked(ctx, reason)
	l.Logger.WarnContext(ctx, "遥测日志来源待核对", "class", reason.String(), "reason", errorx.ReasonOf(err),
		log.Err(err))
}

// LogRetirement 在启动后归档旧来源代留下的登记。旧副本可能还在运行，要等它们让出分区。
// 归档之前，跨越旧登记的窗口只会等待，不会得出错误的结论，因此不影响就绪。
type LogRetirement struct {
	// Retire 归档旧登记，返回是否已没有需要归档的内容。
	Retire  func(ctx context.Context) (bool, error)
	Clock   clock.Clock
	Logger  *slog.Logger
	Metrics *observe.Metrics
}

// Name 返回组件名。
func (*LogRetirement) Name() string { return "rule-telemetry-retirement" }

// Run 归档完成后等待 ctx 取消。
func (l *LogRetirement) Run(ctx context.Context) error {
	until(ctx, l.Clock, l.Retire, func(err error) {
		l.Metrics.Blocked(ctx, observe.SourceCheck)
		l.Logger.WarnContext(ctx, "旧来源代的遥测日志登记暂不能归档，稍后重试", log.Err(err))
	})
	<-ctx.Done()
	return nil
}

// ClaimJournal 在认领和让出分区时通知读者清除内存状态。
type ClaimJournal struct {
	telemetry.Journal
	Reset func(partition int)
}

// Claim 认领分区。
func (j ClaimJournal) Claim(ctx context.Context, reader string, p int, owner uuid.UUID) (*telemetry.Claim, error) {
	claim, err := j.Journal.Claim(ctx, reader, p, owner)
	if err == nil && claim != nil {
		j.Reset(p)
	}
	return claim, err
}

// Release 让出分区。处理此时已经停止，保留的记录由接管者重读。
func (j ClaimJournal) Release(ctx context.Context, c *telemetry.Claim) error {
	j.Reset(c.Partition)
	return j.Journal.Release(ctx, c)
}
