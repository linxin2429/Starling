package tdengine

import (
	"context"
	"errors"
	"time"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/verify"
)

const segmentLimit = 4096

// countWindows 仅在单条查询超时后按自然分钟拆分，不按设备 ID 缩小集合，以保留额外分组检测。
func countWindows(ctx context.Context, s verify.Series,
	fetch func(verify.Series) ([]verify.Cell, error),
) ([]verify.Cell, error) {
	rows, err := fetch(s)
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		return rows, err
	}
	const minute = int64(time.Minute / time.Millisecond)
	start, last := s.Start/minute, (s.End-1)/minute
	if start >= last {
		return nil, err
	}
	a, b := s, s
	a.End = (start + (last-start+1)/2) * minute
	b.Start = a.End
	left, err := countWindows(ctx, a, fetch)
	if err != nil {
		return nil, err
	}
	right, err := countWindows(ctx, b, fetch)
	if err != nil {
		return nil, err
	}
	return append(left, right...), nil
}

// readSegments 只拉取有限列与短区间，避免每个北向分页对整个产品重复排序或扫描。
func readSegments[T any](ctx context.Context, series verify.Series,
	fetch func(verify.Series) ([]T, error),
) ([]T, error) {
	const step = int64(5 * time.Minute / time.Millisecond)
	var out []T
	for s := series; s.Start < series.End; s.Start = s.End {
		s.End = min(series.End, s.Start+step)
		if err := readSegment(ctx, s, fetch, &out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// 用额外一行检测截断。超量区间按毫秒二分并丢弃父区间结果，即使不同子表有相同 (ts, mid) 也不会越过重复行。
func readSegment[T any](ctx context.Context, s verify.Series, fetch func(verify.Series) ([]T, error), out *[]T) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	rows, err := fetch(s)
	if err != nil {
		return err
	}
	if len(rows) <= segmentLimit {
		*out = append(*out, rows...)
		return nil
	}
	if s.End-s.Start <= 1 {
		return errors.New("同一产品单毫秒内的归档行超过核对上限")
	}
	a, b := s, s
	a.End = s.Start + (s.End-s.Start)/2
	b.Start = a.End
	if err := readSegment(ctx, a, fetch, out); err != nil {
		return err
	}
	return readSegment(ctx, b, fetch, out)
}
