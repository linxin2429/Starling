package audit

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// RoundOptions 指定平台扫描的应用池、审计记录器和固定范围，每副本的每个入口独立配置。
type RoundOptions struct {
	App      *db.DB
	Recorder *Recorder
	Instance string
	Scope    string
	// Period 为零时一次调用对应一个轮次。持续任务按观测周期汇总，另可显式 Flush。
	Period time.Duration
	// Clock 默认沿用 Recorder 的时钟。IDs 为空时按轮次开始时间生成 UUIDv7。
	Clock clock.Clock
	IDs   idgen.Generator
}

// Round 在平台只读查询前后用应用池独立提交审计，不持有平台池或启动后台任务。
// 同一入口的调用串行执行。服务应在扫描退出后、关闭应用池前调用 Close。
type Round struct {
	opts   RoundOptions
	gate   chan struct{}
	closed atomic.Bool
	active *scanRound
}

type scanRound struct {
	id            string
	start, finish time.Time
	count         roundCount
	sealed        bool
	unknownStart  *roundRecord
	end           *roundRecord
}

// NewRound 创建审计入口。Scope 是固定的 subject 动作名，不得由租户数据或请求拼接。
func NewRound(o RoundOptions) (*Round, error) {
	if o.App == nil || o.Recorder == nil || o.Recorder.writer == nil {
		return nil, errors.New("audit: 平台扫描必须配置应用池及事务审计记录器")
	}
	if !tokenPattern.MatchString(o.Scope) || o.Period < 0 {
		return nil, errors.New("audit: 平台扫描范围或周期不合法")
	}
	if strings.TrimSpace(o.Instance) == "" || len(o.Instance) > 256 || !utf8.ValidString(o.Instance) ||
		strings.ContainsAny(o.Instance, "\x00\r\n") {
		return nil, errors.New("audit: 缺少合法的平台扫描实例名")
	}
	if o.Clock == nil {
		o.Clock = o.Recorder.clock
	}
	if o.Clock == nil {
		return nil, errors.New("audit: 平台扫描缺少时钟")
	}
	return &Round{opts: o, gate: make(chan struct{}, 1)}, nil
}

// Run 审计一页平台只读查询。read 在开始审计提交后才会被调用，返回候选行数和查询错误。
func (r *Round) Run(ctx context.Context, read func(context.Context) (int64, error)) error {
	if read == nil {
		return errors.New("audit: 缺少平台扫描回调")
	}
	return r.RunPages(ctx, func(ctx context.Context, page func(int64, error)) error {
		n, err := read(ctx)
		page(n, err)
		return err
	})
}

// RunPages 审计一个多页任务。每次取页结束后串行调用 page(候选行数, 错误)，不得在返回后继续使用。
// read 自行在平台池开启只读事务，不得递归调用同一个 Round。汇总错误与最后一页错误不重复计数。
func (r *Round) RunPages(ctx context.Context, read func(context.Context, func(int64, error)) error) error {
	if read == nil {
		return errors.New("audit: 缺少平台扫描回调")
	}
	return r.RunStats(ctx, func(ctx context.Context, page func(int64, error)) (RoundStats, error) {
		return RoundStats{}, read(ctx, page)
	})
}

// RunStats 在逐页统计之外汇总本次任务的固定业务计数，用于采样和带租约的巡检。
func (r *Round) RunStats(ctx context.Context,
	read func(context.Context, func(int64, error)) (RoundStats, error),
) error {
	if read == nil {
		return errors.New("audit: 缺少平台扫描回调")
	}
	if err := r.enter(ctx); err != nil {
		return err
	}
	defer r.leave()
	if r.closed.Load() {
		return errors.New("audit: 平台扫描入口已经关闭")
	}
	if err := r.prepare(ctx); err != nil {
		return err
	}
	err := r.active.scan(ctx, read)
	if !r.due() {
		return err
	}
	if ctx.Err() != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
	}
	return errors.Join(err, r.flush(ctx))
}

func (r *Round) enter(ctx context.Context) error {
	if _, nested := db.TxFromContext(ctx); nested || db.IsPlatform(ctx) {
		return errors.New("audit: 平台扫描须在应用和平台事务之外启动")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case r.gate <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Round) leave() { <-r.gate }

func (r *Round) due() bool {
	s := r.active
	return s != nil && (s.sealed || r.opts.Period == 0 || !r.opts.Clock.Now().Before(s.start.Add(r.opts.Period)))
}

func (r *Round) prepare(ctx context.Context) error {
	if r.due() {
		if err := r.flush(ctx); err != nil {
			return err
		}
	}
	if r.active != nil {
		return nil
	}
	start := r.opts.Clock.Now().UTC()
	var id uuid.UUID
	if r.opts.IDs == nil {
		id = idgen.NewV7At(start)
	} else {
		id = r.opts.IDs.New()
	}
	if id.Version() != 7 || id.Variant() != uuid.RFC4122 {
		return errors.New("audit: 平台扫描轮次必须为 UUIDv7")
	}
	s := &scanRound{id: id.String(), start: start}
	record, err := r.record(ctx, s)
	if err != nil {
		return err
	}
	if err := r.persist(ctx, record); err != nil {
		if record.uncertain {
			s.unknownStart, s.sealed = record, true
			s.count.failure(err)
			r.active = s
		}
		return fmt.Errorf("audit: 开始平台扫描 %s: %w", r.opts.Scope, err)
	}
	r.active = s
	return nil
}

// Flush 结算当前轮次。失败时保留原始事件和统计，成功结算前不再放行下一次平台读。
func (r *Round) Flush(ctx context.Context) error {
	if err := r.enter(ctx); err != nil {
		return err
	}
	defer r.leave()
	return r.flush(ctx)
}

func (r *Round) flush(ctx context.Context) error {
	s := r.active
	if s == nil {
		return nil
	}
	if s.unknownStart != nil {
		found, err := r.confirm(ctx, s.unknownStart)
		if err != nil {
			return err
		}
		if !found {
			r.active = nil
			return nil
		}
		s.unknownStart = nil
	}
	s.sealed = true
	if s.end == nil {
		s.finish = r.opts.Clock.Now().UTC()
		record, err := r.record(ctx, s)
		if err != nil {
			return err
		}
		s.end = record
	}
	if err := r.persist(ctx, s.end); err != nil {
		return fmt.Errorf("audit: 结算平台扫描 %s: %w", r.opts.Scope, err)
	}
	r.active = nil
	return nil
}

// Close 停止接受新读并结算剩余轮次。关池前可使用仍有效的停机上下文重试。
func (r *Round) Close(ctx context.Context) error {
	r.closed.Store(true)
	return r.Flush(ctx)
}
