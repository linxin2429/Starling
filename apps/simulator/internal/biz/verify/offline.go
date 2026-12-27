package verify

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
)

// Status 保留上下线状态与 mid，用于重复投递和双向计数检查。
type Status struct{ Device, Mid, State string }

type history map[string][]ledger.Connection

func (e *Engine) history() (history, error) {
	records, err := e.Records.Connections()
	if err != nil {
		return nil, err
	}
	result := make(history, len(e.devices))
	for _, c := range records {
		if e.devices[c.DeviceID] == nil || c.MS < e.span.Start || c.MS >= e.span.End ||
			c.Event != "up" && c.Event != "down" {
			return nil, errors.New("连接事件的设备、时间或类型非法")
		}
		result[c.DeviceID] = append(result[c.DeviceID], c)
	}
	for _, events := range result {
		slices.SortStableFunc(events, func(a, b ledger.Connection) int { return cmp.Compare(a.MS, b.MS) })
		for i, c := range events {
			if (c.Event == "down") != (i%2 == 1) || c.Final && (c.Event != "down" || i != len(events)-1) {
				return nil, errors.New("连接事件不交替或最终离线后仍有事件")
			}
		}
	}
	return result, nil
}

// checkFault 区分不能推算预期的注入、错误的降级与可容忍的额外条数。
func checkFault(o Options) (allow int64, invalid string, err error) {
	causes := []string{"scheduler", "quota", "product_config", "session_read"}
	if !slices.Contains([]string{"none", "processor", "scheduler", "valkey"}, o.Fault) ||
		len(o.Degraded) != len(causes) {
		return 0, "", ErrConfiguration
	}
	for _, name := range causes {
		n, ok := o.Degraded[name]
		if !ok || n < 0 {
			return 0, "", ErrConfiguration
		}
		switch {
		case n == 0, o.Fault == "processor" && name == "scheduler":
		case o.Fault == "scheduler" && name == "scheduler", o.Fault == "valkey" && name == "session_read":
			allow = n
		default:
			invalid = "无法推算预期条数的降级：" + name
		}
	}
	return allow, invalid, nil
}

func (e *Engine) offline(ctx context.Context, o Options) (checker, error) {
	allow, invalid, err := checkFault(o)
	if err != nil {
		return nil, err
	}
	if err := e.delay(ctx, e.Clock.Until(o.At.Add(2*time.Second))); err != nil {
		return nil, err
	}
	records, err := e.history()
	if err != nil {
		return nil, err
	}
	at := o.At.UnixMilli()
	if at < e.span.Start {
		return nil, ErrConfiguration
	}
	return func(ctx context.Context, r *Result) error {
		if invalid != "" {
			r.ExitCode = 4
			r.Reason = invalid
			return nil
		}
		if o.Fault == "processor" && o.Degraded["scheduler"] > 0 {
			r.wrong(Issue{Kind: "offline", Diagnosis: "重启 processor 时不应发生 scheduler 降级"})
		}
		actual, err := e.statusCounts(ctx, r, min(e.span.End, at+1))
		if err != nil {
			return err
		}
		expected, reason := e.expectedStatuses(records, o.Fault, at, e.Clock.Now().UnixMilli())
		if reason != "" {
			r.ExitCode = 4
			r.Reason = reason
			return nil
		}
		r.Excluded = int64(len(e.devices) - len(expected.offline))
		compareState(r, "offline", expected.offline, actual.offline, allow)
		if e.outage {
			compareState(r, "online", expected.online, actual.online, 0)
			r.requireRows("online", "offline")
		}
		return nil
	}, nil
}

func (e *Engine) expectedStatuses(records history, fault string, at, read int64) (stateTotals, string) {
	counts := stateTotals{map[string]int64{}, map[string]int64{}}
	var invalid string
	for id, p := range e.devices {
		n, uncertain, unexpected := expectedOffline(records[id], p.DebounceMS, at, read)
		if unexpected && fault != "none" {
			invalid = "故障期间发生非主动断开"
		}
		if !uncertain {
			counts.offline[id] = n
		}
		if e.outage {
			counts.online[id] = expectedOnline(records[id], at)
			if uncertain || counts.online[id] == 0 {
				invalid = "停机场景含无法核对的状态窗口或缺失连接记录"
			}
		}
	}
	return counts, invalid
}

func expectedOnline(events []ledger.Connection, at int64) int64 {
	var n int64
	for _, event := range events {
		if event.MS <= at && event.Event == "up" {
			n++
		}
	}
	return n
}

// expectedOffline 按检查时刻 at 认定必须已有的记录。读库完成时刻 read 更晚，
// 这段时间内到期的防抖也会产出断开时间不晚于 at 的记录，因此按 read 判断能否认定没有记录。
func expectedOffline(events []ledger.Connection, d, at, read int64) (n int64, uncertain, unexpected bool) {
	for i := 1; i < len(events) && events[i].MS <= at; i += 2 {
		c := events[i]
		unexpected = unexpected || c.By != "sim"
		// 协议 §11.7 中 0x87 对应协议错误，需要防抖。仅接管、管理断开、持续超限立即离线。
		if d == 0 || c.By != "sim" && (c.Code == 0x8e || c.Code == 0x98 || c.Code == 0x96) {
			n++
			continue
		}
		next := read
		if i+1 < len(events) {
			next = min(next, events[i+1].MS)
		}
		switch {
		case min(at, next)-c.MS > d+2000:
			n++
		case next-c.MS >= d-1000:
			uncertain = true
		}
	}
	return n, uncertain, unexpected
}

type stateTotals struct {
	offline, online map[string]int64
}

func (e *Engine) statusCounts(ctx context.Context, r *Result, end int64) (stateTotals, error) {
	counts := stateTotals{map[string]int64{}, map[string]int64{}}
	seen := map[string]bool{}
	for _, p := range e.products {
		series := e.series(p, Span{e.span.Start, end})
		rows, err := e.TD.Statuses(ctx, series, e.outage)
		if err != nil {
			return stateTotals{}, err
		}
		for _, row := range rows {
			if e.devices[row.Device] != p || row.Mid == "" {
				return stateTotals{}, errors.New("状态记录的设备或 mid 非法")
			}
			if seen[row.Mid] {
				r.wrong(Issue{Kind: row.State, Device: row.Device, Mid: row.Mid, Diagnosis: "状态记录 mid 重复"})
			}
			seen[row.Mid] = true
			switch row.State {
			case "offline":
				counts.offline[row.Device]++
			case "online":
				counts.online[row.Device]++
			default:
				return stateTotals{}, errors.New("未知的设备状态")
			}
		}
	}
	return counts, nil
}

func compareState(r *Result, state string, expected, actual map[string]int64, allow int64) {
	beforeExpected, beforeActual := r.Expected, r.Actual
	var extra int64
	var examples []Issue
	for id, want := range expected {
		seen := actual[id]
		r.Compared++
		r.Expected += want
		r.Actual += seen
		issue := Issue{Kind: state, Device: id, Expected: want, Actual: seen}
		switch {
		case seen < want:
			r.Missing += want - seen
			r.retry = true
			r.issue(issue)
		case seen > want:
			extra += seen - want
			if len(examples) < 100 {
				examples = append(examples, issue)
			}
		}
	}
	r.recordRows(state, r.Expected-beforeExpected, r.Actual-beforeActual)
	if extra > allow {
		r.Extra += extra - allow
		for _, issue := range examples {
			r.issue(issue)
		}
	}
}
