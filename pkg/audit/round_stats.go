package audit

import (
	"context"
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// RoundStats 提供固定维度的附加计数，避免原始错误、用户数据或任意标签进入审计。
// WindowEnd 表示逐次采样的 UTC 窗口末端，其余字段为本次调用的非负增量。
type RoundStats struct {
	WindowEnd                                            time.Time
	Processed, Failed, Lost, Skipped, Duplicate, Deleted int64
}

type roundCount struct {
	RoundStats
	pages, empty, rows, failures int64
	canceled                     bool
	reason                       string
}

func (s *scanRound) scan(ctx context.Context,
	read func(context.Context, func(int64, error)) (RoundStats, error),
) error {
	// 回调异常退出时保留失败轮次，交由下一次调用或停机收尾，不能误报成功。
	returned := false
	defer func() {
		if !returned {
			s.count.failure(errors.New("audit: 平台扫描异常退出"))
			s.sealed = true
		}
	}()
	before := s.count.failures
	err := ctx.Err()
	if err == nil {
		var stats RoundStats
		stats, err = read(ctx, s.count.page)
		s.count.merge(stats)
	}
	returned = true
	// 只读取一次结束状态，避免恰好到来的取消把成功结果拆成互相矛盾的状态与错误计数。
	stopped := ctx.Err()
	if err == nil {
		err = stopped
	}
	if err != nil && before == s.count.failures {
		s.count.failure(err)
	}
	if errors.Is(stopped, context.Canceled) || errorx.IsCode(err, errorx.CodeCanceled) {
		s.count.canceled, s.count.reason = true, errorx.ReasonCanceled
	}
	if s.count.canceled || stopped != nil {
		s.sealed = true
	}
	return err
}

func (c *roundCount) merge(s RoundStats) {
	c.Processed += max(0, s.Processed)
	c.Failed += max(0, s.Failed)
	c.Lost += max(0, s.Lost)
	c.Skipped += max(0, s.Skipped)
	c.Duplicate += max(0, s.Duplicate)
	c.Deleted += max(0, s.Deleted)
	if !s.WindowEnd.IsZero() {
		c.WindowEnd = s.WindowEnd.UTC()
	}
}

func (c *roundCount) page(rows int64, err error) {
	c.pages++
	c.rows += max(0, rows)
	if err != nil {
		c.failure(err)
	} else if rows == 0 {
		c.empty++
	}
}

func (c *roundCount) failure(err error) {
	c.failures++
	if errors.Is(err, context.Canceled) || errorx.IsCode(err, errorx.CodeCanceled) {
		c.canceled, c.reason = true, errorx.ReasonCanceled
	} else if !c.canceled {
		c.reason = errorx.ReasonOf(db.MapError(err))
		if !reasonPattern.MatchString(c.reason) {
			c.reason = errorx.ReasonInternal
		}
	}
}

func (s *scanRound) status() string {
	switch {
	case !s.sealed:
		return "STARTED"
	case s.count.canceled:
		return "CANCELED"
	case s.count.failures > 0:
		return "FAILED"
	default:
		return "SUCCEEDED"
	}
}

func (r *Round) values(s *scanRound) map[string]any {
	c := s.count
	out := map[string]any{
		"round_id": s.id, "instance": r.opts.Instance, "scope": r.opts.Scope,
		"state": s.status(), "started_at": s.start.Format(time.RFC3339Nano),
		"pages": c.pages, "empty_pages": c.empty, "rows": c.rows, "errors": c.failures,
		"canceled": c.canceled, "reason": c.reason,
		"processed": c.Processed, "failed": c.Failed, "lost": c.Lost, "skipped": c.Skipped,
		"duplicate": c.Duplicate, "deleted": c.Deleted,
	}
	if s.sealed {
		out["finished_at"] = s.finish.Format(time.RFC3339Nano)
	}
	if !c.WindowEnd.IsZero() && r.opts.Period == 0 {
		out["window_end"] = c.WindowEnd.Format(time.RFC3339Nano)
	}
	return out
}
