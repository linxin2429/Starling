package workflow

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

// firstCheckRetry 是还有持久组没有放行时的重试间隔，不能等到下一次每分钟的巡检才开始领取。
const firstCheckRetry = 5 * time.Second

// SourceJournal 在每批确认前登记证据，并在后台独立复核物理来源。
type SourceJournal interface {
	InspectSource(ctx context.Context, stream, durable string) error
	RecordSource(ctx context.Context, stream, durable string, records []wf.SourceReceipt) error
}

// PullControl 只暂停拉取和新处理。已提交的确认、死信转存和队列续期仍由公共消费者完成。
type PullControl interface {
	Pause()
	Resume()
}

type pullGate struct {
	mu           sync.Mutex
	consumer     PullControl
	streams      []string
	active       int
	full, paused bool
	// admitted 表示全部来源都已核对过，并且至少有一条没有封存。核对之前领取的投递可能来自重建之前的流，登记时认不出来。
	// 全部封存时可能连到了另一套 NATS，不能处理它的消息。
	admitted bool
	until    time.Time
}

func (g *pullGate) apply() {
	stop := g.full || !g.admitted || !g.until.IsZero()
	if stop == g.paused {
		return
	}
	g.paused = stop
	if stop {
		g.consumer.Pause()
	} else {
		g.consumer.Resume()
	}
}

func (g *pullGate) begin() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.active++
}

func (g *pullGate) finish(c clock.Clock) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.active--
	// Handler 返回后公共消费层才执行 InProgress 和入队，不能在长事务返回的同时解除暂停。
	if g.active == 0 && !g.until.IsZero() {
		g.until = c.Now().Add(time.Second)
	}
}

func (g *pullGate) hold(at time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	// 由消费者本地再试原投递，依赖仍有故障则重新熔断，JetStream 投递次数保持不变。
	g.until = at.Add(time.Second)
	g.apply()
}

func (g *pullGate) refresh(now time.Time, full bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.full = full
	if g.active == 0 && !now.Before(g.until) {
		g.until = time.Time{}
	}
	g.apply()
}

func (g *pullGate) admit(ok bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.admitted = ok
	g.apply()
}

func (g *pullGate) ready() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.admitted
}

// Intake 合并依赖中断与归档预留区告警。启动前逐个绑定，运行期间不增加或删除消费者。
type Intake struct {
	Clock    clock.Clock
	Journal  SourceJournal
	Capacity func(context.Context) error
	Logger   *slog.Logger
	Metrics  *observe.Metrics
	gates    map[string]*pullGate
	alerts   chan struct{}
}

func newInput(durable string) bool {
	return durable == "rule-eval" || durable == "rule-security"
}

// Bind 在启动消费者之前安装该持久组独立的暂停端口。来源首次核对之前不领取，新输入还要等容量检查成功。
// 只影响领取，不影响就绪。
func (m *Intake) Bind(spec mq.ConsumerSpec, c PullControl) {
	if m.gates == nil {
		m.gates = map[string]*pullGate{}
		m.alerts = make(chan struct{}, 1)
	}
	g := &pullGate{consumer: c, streams: spec.Streams, full: newInput(spec.Durable)}
	g.apply()
	m.gates[spec.Durable] = g
}

// Name 标识规则来源恢复协程。
func (m *Intake) Name() string { return "rule-intake" }

// Full 返回归档预留区是否要求暂停该持久组的新输入。首次容量检查成功前视为已满。
func (m *Intake) Full(durable string) bool {
	g := m.gates[durable]
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.full
}

// audit 核对一个持久组的全部来源，返回是否满足 pullGate.admitted 的条件，满足时放行。
// 流与启动时不同时停止领取，并把其余来源核对完再返回：连到另一套 NATS 时它们也要封存。
func (m *Intake) audit(ctx context.Context, name string, streams []string) (admitted bool, err error) {
	var errs []error
	var renewed error
	var sealed int
	for _, stream := range streams {
		if ctx.Err() != nil {
			return false, errors.Join(renewed, ctx.Err())
		}
		err := m.Journal.InspectSource(ctx, stream, name)
		if errors.Is(err, wf.ErrSourceRenewed) {
			if renewed == nil {
				renewed = err
				m.gates[name].admit(false)
			}
			continue
		}
		if errors.Is(err, wf.ErrSourceSealed) {
			sealed++
		}
		if err != nil {
			errs = append(errs, err)
		}
	}
	if renewed != nil {
		return false, renewed
	}
	admitted = len(errs) == sealed && sealed < len(streams)
	if admitted {
		m.gates[name].admit(true)
	}
	return admitted, errors.Join(errs...)
}

func (m *Intake) failure(ctx context.Context, name string, reason observe.Reason, err error) {
	m.Metrics.Blocked(ctx, reason)
	if m.Logger != nil && ctx.Err() == nil {
		m.Logger.WarnContext(ctx, "规则输入待核对", "durable", name, "class", reason.String(),
			"reason", errorx.ReasonOf(err))
	}
}

// 死信回调和转存共用处理时限。只留一个待查标志，不等待 I/O，也不按死信条数扫描所有分区。
func (m *Intake) alert() {
	select {
	case m.alerts <- struct{}{}:
	default:
	}
}

// inspect 巡检全部来源，返回各持久组是否都已放行。流与启动时不同时返回错误，使进程退出并由编排重新启动：
// 本地可能还保留着别的流的投递，它们不能确认，也不能登记。
func (m *Intake) inspect(ctx context.Context) (admitted bool, err error) {
	admitted = true
	var renewed error
	for name, g := range m.gates {
		op, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, err := m.audit(op, name, g.streams)
		cancel()
		switch {
		case errors.Is(err, wf.ErrSourceRenewed):
			renewed = err
		case err != nil:
			m.failure(ctx, name, observe.SourceCheck, err)
		default:
		}
		admitted = admitted && g.ready()
	}
	return admitted && renewed == nil, renewed
}

func (m *Intake) update(ctx context.Context) {
	op, cancel := context.WithTimeout(ctx, time.Second)
	err := m.Capacity(op)
	cancel()
	if err != nil {
		m.failure(ctx, "rule-eval", observe.ArchiveCapacity, err)
	}
	now := m.Clock.Now()
	for name, g := range m.gates {
		g.refresh(now, newInput(name) && err != nil)
	}
}

// Run 分开巡检与恢复时钟。即使来源不可用，也不阻塞其他持久组的独立恢复。
func (m *Intake) Run(ctx context.Context) error {
	group, inner := errgroup.WithContext(ctx)
	group.Go(func() error {
		tick := m.Clock.NewTicker(time.Second)
		defer tick.Stop()
		for inner.Err() == nil {
			m.update(inner)
			select {
			case <-inner.Done():
				return nil
			case <-tick.C():
			}
		}
		return nil
	})

	group.Go(func() error {
		tick := m.Clock.NewTicker(time.Minute)
		defer tick.Stop()
		for inner.Err() == nil {
			admitted, err := m.inspect(inner)
			if err != nil {
				return err
			}
			var retry <-chan time.Time
			if !admitted {
				retry = m.Clock.After(firstCheckRetry)
			}
			select {
			case <-inner.Done():
				return nil
			case <-retry:
			case <-tick.C():
			case <-m.alerts:
			}
		}
		return nil
	})
	return group.Wait()
}

func dependency(err error) bool {
	if err == nil || mq.IsPermanent(err) || errors.Is(err, mq.ErrSkip) || errors.Is(err, wf.ErrSourceBacklog) {
		return false
	}
	// 尚未取得适用范围和授权证明时，不能把未知判断为无匹配并确认消息。
	if errorx.IsReason(err, scopeIncomplete) {
		return true
	}
	switch errorx.CodeOf(err) {
	case errorx.CodeUnavailable, errorx.CodeDeadlineExceeded, errorx.CodeInternal, errorx.CodeUnknown,
		errorx.CodeCanceled, errorx.CodeResourceExhausted:
		return true
	default:
		return false
	}
}
