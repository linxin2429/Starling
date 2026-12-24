package data

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

// summary 的时延按毫秒保存，P99 取排序后的向上取整位置，不在相邻样本间插值。
type summary struct {
	Count   int     `json:"count"`
	P99     float64 `json:"p99_ms"`
	Maximum float64 `json:"max_ms"`
}

func quantile(durations []time.Duration) summary {
	if len(durations) == 0 {
		return summary{}
	}
	ordered := slices.Clone(durations)
	slices.Sort(ordered)
	n := len(ordered)
	return summary{
		Count: n, P99: float64(ordered[(99*n+99)/100-1]) / float64(time.Millisecond),
		Maximum: float64(ordered[n-1]) / float64(time.Millisecond),
	}
}

func (m measurements) summarize() map[string]summary {
	out := make(map[string]summary, len(m))
	for name, samples := range m {
		out[name] = quantile(samples)
	}
	return out
}

type record struct {
	RunID    string             `json:"run_id"`
	Schema   map[string]summary `json:"schema"`
	Baseline map[string]summary `json:"baseline"`
	Isolated map[string]summary `json:"isolated"`
	Pressure []saturation       `json:"pressure_by_minute"`
}

func (r record) check() error {
	var failures []error
	for _, mode := range []string{createdTable, addedColumn, widerText} {
		if v := r.Schema[mode]; v.Count < 100 || v.P99 <= 0 || v.P99 >= 5000 {
			failures = append(failures, fmt.Errorf("G5 %s 样本数 %d、P99 %.2f ms，要求 100 条且 P99 < 5 秒",
				mode, v.Count, v.P99))
		}
	}
	for name, maxMS := range map[string]float64{latest: 100, raw: 500, aggregate: 2000} {
		b, q := r.Baseline[name], r.Isolated[name]
		if b.Count < 100 || q.Count < 100 || b.P99 <= 0 || q.P99 <= 0 {
			failures = append(failures, fmt.Errorf("%s 两组有效样本均需至少 100 条", name))
			continue
		}
		if b.P99 >= maxMS {
			failures = append(failures, fmt.Errorf("G6 %s P99 %.2f ms，要求低于 %.0f ms", name, b.P99, maxMS))
		}
		if q.P99 >= 1.2*b.P99 {
			failures = append(failures, fmt.Errorf("G7 %s P99 %.2f ms，相比 %.2f ms 增长至少 20%%", name, q.P99, b.P99))
		}
	}
	return errors.Join(append(failures, r.checkPressure())...)
}

func (r record) checkPressure() error {
	var failures []error
	if len(r.Pressure) < 2 {
		failures = append(failures, errors.New("G7 压力阶段不足两分钟"))
	}
	for i, p := range r.Pressure {
		if p.Timeouts == 0 || p.Limited == 0 || p.ServerTimeouts <= 0 || p.ServerRejections <= 0 {
			failures = append(failures, fmt.Errorf("G7 第 %d 分钟未持续占满名额并超时，网关与服务端统计为 %+v", i+1, p))
		}
	}
	return errors.Join(failures...)
}

// queryPhase 使用相同的固定请求频率、设备顺序和查询窗口长度测量另一租户。
// 压力组独立记录每分钟实际超时与拒绝，负载不足时不能得出隔离通过的结论。
func queryPhase(ctx context.Context, normal, heavy reader, start time.Time, minutes, workers int,
) (measurements, []saturation, error) {
	if err := waitUntil(ctx, normal.clk, start); err != nil {
		return nil, nil, err
	}
	end := start.Add(time.Duration(minutes) * time.Minute)
	var mu sync.Mutex
	result := make(measurements)
	pressureSamples := make([]saturation, minutes)
	g, ctx := errgroup.WithContext(ctx)
	for i := range workers {
		g.Go(func() error {
			samples := make([]saturation, minutes)
			if err := heavy.stress(ctx, i, start, end, samples); err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			for i, s := range samples {
				pressureSamples[i].merge(s)
			}
			return nil
		})
	}
	for _, kind := range []string{latest, raw, aggregate} {
		g.Go(func() error {
			data, err := normal.sample(ctx, kind, end)
			if err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			result[kind] = data
			return nil
		})
	}
	return result, pressureSamples, g.Wait()
}
