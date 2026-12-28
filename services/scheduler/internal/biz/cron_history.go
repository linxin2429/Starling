package biz

import (
	"context"
	"strconv"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/pagination"
)

const (
	// HistoryRetention 是可核对的终态流水窗口，与分区实际保留期分别计算。
	HistoryRetention = 30 * 24 * time.Hour
	pageLifetime     = 15 * time.Minute
)

// CronQuery 以同一原始水位分页，禁止跨身份或更换已确认水位继续前一轮。
type CronQuery struct {
	CronKey
	AfterSeq  int64
	PageSize  int32
	PageToken string
}

// CronRange 限定分区、流水号与行数，首页的 ThroughSeq 由主库快照固定。
type CronRange struct {
	CronKey
	AfterSeq   int64
	ThroughSeq *int64
	From, To   time.Time
	Limit      int32
}

// Missing 是无法核实的流水号闭区间，不等同于有证据的跳过。
type Missing struct{ Start, End int64 }

// CronPage 明示本页内的缺失范围，调用方必须处理缺口后才能推进连续前缀。
type CronPage struct {
	ThroughSeq int64
	Rows       []Occurrence
	Missing    []Missing
	NextToken  string
}

// GetCron 返回不含快照原文的定义、待发与已决进度，读取不推进任何游标。
func (c *Calendar) GetCron(ctx context.Context, key CronKey) (*CronSchedule, error) {
	if err := validateCronKey(key); err != nil {
		return nil, err
	}
	var plan *CronSchedule
	err := c.opts.Tx.InTx(ctx, key.TenantID, func(ctx context.Context) error {
		var err error
		plan, err = c.cron.Repo.ReadCron(ctx, key)
		return err
	})
	if err != nil {
		return nil, storeError(err)
	}
	if plan == nil {
		return nil, cronMissing()
	}
	return plan, nil
}

func cronMissing() error { return errorx.NotFound(errorx.ReasonNotFound, "周期计划不存在") }

func (q CronQuery) filter() string {
	return pagination.FilterHash("cron_occurrence", q.Owner, q.TenantID.String(), q.Name,
		strconv.FormatInt(q.AfterSeq, 10))
}

func (q CronQuery) scope(codec *pagination.Codec, now time.Time) (CronRange, error) {
	window := CronRange{CronKey: q.CronKey, AfterSeq: q.AfterSeq}
	if q.AfterSeq < 0 {
		return window, errorx.InvalidField("after_seq", "已确认的流水号不能为负")
	}
	if codec == nil {
		return window, ErrUnavailable
	}
	pos, err := codec.Resolve(pagination.Request{PageSize: q.PageSize, PageToken: q.PageToken}, q.filter())
	if err != nil {
		return window, err
	}
	window.Limit = pos.FetchSize()
	if q.PageToken == "" {
		window.From = now.Add(-HistoryRetention)
		window.To = now.Truncate(24 * time.Hour).Add(24 * time.Hour)
		return window, nil
	}
	return decodeRange(window, pos, now)
}

func decodeRange(window CronRange, pos pagination.Position, now time.Time) (CronRange, error) {
	var v [5]int64
	if pos.Offset != 0 || len(pos.Keyset) != len(v) {
		return window, pagination.ErrInvalidPageToken
	}
	for i, field := range pos.Keyset {
		n, err := strconv.ParseInt(field, 10, 64)
		if err != nil {
			return window, pagination.ErrInvalidPageToken
		}
		v[i] = n
	}
	from, to, expires := time.UnixMicro(v[2]).UTC(), time.UnixMicro(v[3]).UTC(), time.UnixMicro(v[4]).UTC()
	if v[0] <= window.AfterSeq || v[1] <= v[0] || !from.Before(to) || !expires.After(now) ||
		!expires.Equal(from.Add(HistoryRetention+pageLifetime)) {
		return window, pagination.ErrInvalidPageToken
	}
	window.AfterSeq, window.ThroughSeq, window.From, window.To = v[0], &v[1], from, to
	return window, nil
}

func (w CronRange) keyset(last, through int64) []string {
	expires := w.From.Add(HistoryRetention + pageLifetime)
	return []string{
		strconv.FormatInt(last, 10), strconv.FormatInt(through, 10), strconv.FormatInt(w.From.UnixMicro(), 10),
		strconv.FormatInt(w.To.UnixMicro(), 10), strconv.FormatInt(expires.UnixMicro(), 10),
	}
}

// History 仅分页查询已定案的前缀，后续修订和并发确认不能扩大本轮上界。
func (c *Calendar) History(ctx context.Context, q CronQuery) (CronPage, error) {
	if err := validateCronKey(q.CronKey); err != nil {
		return CronPage{}, err
	}
	w, err := q.scope(c.cron.Pagination, c.now())
	if err != nil {
		return CronPage{}, err
	}
	var through int64
	var rows []Occurrence
	err = c.opts.Tx.InTx(ctx, w.TenantID, func(ctx context.Context) error {
		var err error
		through, rows, err = c.cron.Repo.History(ctx, w)
		return err
	})
	if err != nil {
		return CronPage{}, storeError(err)
	}
	if w.AfterSeq > through || (w.ThroughSeq != nil && *w.ThroughSeq > through) {
		return CronPage{}, errorx.Aborted(errorx.ReasonConflict, "请求水位高于调度器已定案前缀")
	}
	if w.ThroughSeq != nil {
		through = *w.ThroughSeq
	}
	return w.page(c.cron.Pagination, q.filter(), through, rows)
}

func (w CronRange) page(codec *pagination.Codec, filter string, through int64, rows []Occurrence) (CronPage, error) {
	p := CronPage{ThroughSeq: through, Rows: rows}
	hasMore := len(rows) == int(w.Limit)
	if hasMore {
		p.Rows = rows[:len(rows)-1]
	}
	last := w.AfterSeq
	for i := range p.Rows {
		seq := p.Rows[i].Seq
		if seq <= last || seq > through {
			return CronPage{}, errorx.FailedPrecondition(errorx.ReasonPreconditionFailed, "终态流水顺序异常")
		}
		if seq-last > 1 {
			p.Missing = append(p.Missing, Missing{Start: last + 1, End: seq - 1})
		}
		last = seq
	}
	if !hasMore && last < through {
		p.Missing = append(p.Missing, Missing{Start: last + 1, End: through})
	}
	token, err := codec.NextKeyset(hasMore, w.keyset(last, through), filter)
	p.NextToken = token
	return p, err
}
