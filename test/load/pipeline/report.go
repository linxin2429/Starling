package pipeline

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"time"
)

type report struct {
	ID        string         `json:"run_id"`
	Scenario  string         `json:"scenario"`
	Valid     bool           `json:"valid"`
	Devices   int            `json:"devices"`
	Connected int            `json:"connected"`
	LastUp    int64          `json:"last_up_ms"`
	Replayed  int64          `json:"replayed"`
	Groups    []groupResult  `json:"groups"`
	Seconds   []scriptSecond `json:"seconds"`
	Minutes   []loadMinute   `json:"minutes"`
}
type groupResult struct {
	Phase     string        `json:"phase"`
	Group     string        `json:"group"`
	Sent      int64         `json:"sent"`
	Acked     int64         `json:"acked"`
	Expected  int64         `json:"reply_expected"`
	OK        int64         `json:"ok"`
	Code6801  int64         `json:"code_6801"`
	Code6802  int64         `json:"code_6802"`
	P99       float64       `json:"reply_p99_ms"`
	LastSlow  int64         `json:"last_slow_sent_ms"`
	LastError int64         `json:"last_error_sent_ms"`
	LastOK    int64         `json:"last_success_sent_ms"`
	Unmatched int64         `json:"last_unassigned_6801_ms"`
	Reply     map[int]int64 `json:"reply_histogram"`
}

func (r report) group(phase, group string) (groupResult, error) {
	for i := range r.Groups {
		g := &r.Groups[i]
		if g.Group == group && g.Phase == phase && g.Expected > 0 {
			return *g, nil
		}
	}
	return groupResult{}, invalid("缺少 %s/%s 的有效应答样本", phase, group)
}

func (r report) successful(phase string, names ...string) error {
	for _, name := range names {
		g, err := r.group(phase, name)
		if err != nil {
			return err
		}
		if g.OK != g.Expected {
			return failed("%s/%s 成功 %d，已确认 %d", phase, name, g.OK, g.Expected)
		}
	}
	return nil
}

func (r report) unaffected(phase string, names ...string) error {
	if err := r.successful("before", names...); err != nil {
		return err
	}
	if err := r.successful(phase, names...); err != nil {
		return err
	}
	for _, name := range names {
		g, _ := r.group(phase, name)
		switch r.Scenario {
		case scriptMedium:
			if g.P99 >= 1000 {
				return failed("%s/%s P99 %.2f ms", phase, name, g.P99)
			}
		default:
			b, err := r.group("before", name)
			if err != nil {
				return err
			}
			delta := g.P99 - b.P99
			if delta > 50 || delta == 50 && r.Scenario != scriptSlow {
				return failed("%s/%s P99 增量 %.2f ms", phase, name, delta)
			}
		}
	}
	return nil
}

func (r report) rejected(phase, name string, all, allowTimeout bool) error {
	g, err := r.group(phase, name)
	if err != nil {
		return err
	}
	n := g.Code6801
	if allowTimeout {
		n += g.Code6802
	}
	if n == 0 || all && n != g.Expected {
		return failed("%s/%s 预期错误应答 %d/%d", phase, name, n, g.Expected)
	}
	return nil
}

func (r report) check(l *layout, events map[string]int64) error {
	if !r.Valid || r.ID != l.runID || r.Scenario != l.Name || r.Devices != l.devices() {
		return invalid("报告未通过模拟器有效性检查或与计划不符")
	}
	switch r.Scenario {
	case density:
		return r.checkDensity(l)
	case baseline, singleBaseline, columnSets, outage:
		return r.baselineLoad(10000, l.steady)
	case redelivery:
		if r.Replayed <= 0 {
			return invalid("重发上行未收到肯定确认")
		}
	case smallBaseline:
		return r.baselineLoad(1000, l.steady)
	case killConnector:
		at := events["kill"]
		if at <= 0 || r.LastUp < at {
			return invalid("未观测到 connector 断开后的重连")
		}
		if r.LastUp-at > 120000 {
			return failed("接入节点故障重连超过 120 秒")
		}
	}
	return r.checkScripts()
}

func (r report) checkScripts() error {
	switch r.Scenario {
	case scriptLoop:
		return errors.Join(r.unaffected("fault", "b"), r.successful("before", "y"), r.successful("fault", "y"),
			r.rejected("fault", "x", true, true))
	case scriptAlloc:
		return errors.Join(r.unaffected("fault", "b", "c"), r.rejected("fault", "a", true, true),
			r.unaffected("crash", "c"), r.successful("crash", "b"), r.successful("recover", "b"))
	case scriptDown:
		return errors.Join(r.successful("fault", "a", "b", "c", "d"),
			r.successful("recover", "a", "b"))
	case scriptSlow:
		return errors.Join(r.unaffected("slow", "b", "d"), r.unaffected("large", "b", "d"),
			r.rejected("slow", "a", false, false))
	case scriptMedium:
		return errors.Join(r.unaffected("cost2", "b", "d"), r.unaffected("cost5", "b", "d"),
			r.unaffected("one_processor", "b", "d"))
	case scriptTenant:
		return errors.Join(r.successful("steady", "a"), r.successful("backlog", "a"), r.successful("rolling", "a"))
	}
	return nil
}

func (j *job) repeats() error {
	var response struct {
		Repeated int `json:"repeated_ids"`
		Executed int `json:"repeated_executed_ids"`
	}
	if err := readJSON(filepath.Join(j.l.runDir, "verify-downlink.json"), &response); err != nil {
		return err
	}
	j.r.observe("repeated_ids", float64(response.Repeated))
	j.r.observe("repeated_executed_ids", float64(response.Executed))
	if response.Repeated < 10 {
		return invalid("只有 %d 条指令在设备侧收到多次", response.Repeated)
	}
	if response.Executed <= 0 || response.Executed > response.Repeated {
		return invalid("重复到达、仅执行一次并成功归档的指令样本数异常 %d/%d", response.Executed, response.Repeated)
	}
	return nil
}

func (j *job) p99(ctx context.Context, p period) error {
	var errs []error
	for _, metric := range []struct {
		name, series string
		limit        float64
	}{
		{"processor", `iot_processor_process_duration_seconds_bucket{source="uplink"}`, 1},
		{"tdengine", `iot_data_writer_end_to_end_seconds_bucket{consumer="data-writer-tdengine"}`, 1},
		{"latest", `iot_data_writer_end_to_end_seconds_bucket{consumer="data-writer-latest"}`, 0.3},
	} {
		expr := "histogram_quantile(0.99,sum by(le)(increase(" + metric.series + "[$window])))"
		v, err := j.monitor.phase(ctx, p, expr)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		j.r.observe("steady."+metric.name+"_p99_seconds", v)
		if v >= metric.limit {
			errs = append(errs, failed("%s P99 为 %.3fs，应小于 %.3fs", metric.name, v, metric.limit))
		}
	}
	return errors.Join(errs...)
}

func (j *job) execution(ctx context.Context, p period) (float64, float64, error) {
	labels := `{pool="` + j.users["a"].Pool + `"}`
	count, err := j.monitor.increase(ctx, p, "iot_script_exec_duration_seconds_count"+labels)
	if err != nil {
		return 0, 0, err
	}
	if count <= 0 {
		return 0, 0, invalid("%s 脚本池没有执行样本", p.Name)
	}
	sum, err := j.monitor.increase(ctx, p, "iot_script_exec_duration_seconds_sum"+labels)
	return sum / count, count, err
}

func (j *job) cost(ctx context.Context, t timeline, r report, p period, target time.Duration) error {
	a, err := r.group(p.Name, "a")
	if err != nil {
		return err
	}
	if a.Code6802 > 0 {
		return invalid("%s 的 A 出现脚本超时", p.Name)
	}
	actual, count, err := j.execution(ctx, p)
	if err != nil {
		return err
	}
	expected := target.Seconds()
	if j.l.Name != scriptTenant {
		before, err := t.phase("before")
		if err != nil {
			return err
		}
		normal, _, err := j.execution(ctx, before)
		if err != nil {
			return err
		}
		b, err := r.group(p.Name, "b")
		if err != nil {
			return err
		}
		// raw4 成功上报包含逐条解码和应答编码。转存或 6801 不代表 A 实际执行了两次。
		bCalls := 2 * float64(b.OK)
		if normal <= 0 || count <= bCalls {
			return invalid("%s 缺少正常执行基线或 A 的执行样本", p.Name)
		}
		expected = (expected*(count-bCalls) + normal*bCalls) / count
	}
	j.r.observe(p.Name+".actual_exec_ms", 1000*actual)
	j.r.observe(p.Name+".target_exec_ms", 1000*expected)
	if expected <= 0 || math.Abs(actual-expected) > 0.15*expected {
		return invalid("%s 平均执行耗时 %.3fms，目标 %.3fms", p.Name, 1000*actual, 1000*expected)
	}
	return nil
}

func (j *job) unchanged(ctx context.Context, p period, series string) error {
	v, err := j.monitor.increase(ctx, p, series)
	if err != nil {
		return err
	}
	if v > 0 {
		return failed("%s 期间 %s 增长 %.1f", p.Name, series, v)
	}
	return nil
}

func (j *job) zero(ctx context.Context, p period, series string) error {
	v, err := j.monitor.phase(ctx, p, "max(max_over_time("+series+"[$window]))")
	if err != nil {
		return err
	}
	if v > 0 {
		return failed("%s 期间 %s 出现非零值", p.Name, series)
	}
	return nil
}

func (j *job) tenant(ctx context.Context, p period) error {
	label := `pool="` + j.users["a"].Pool + `"`
	if p.Name == "steady" {
		return j.unchanged(ctx, p, `iot_processor_script_retry_total{reason="tenant_overload",`+label+"}")
	}
	return errors.Join(
		j.unchanged(ctx, p, `iot_script_rejections_total{reason="tenant_busy",`+label+"}"),
		j.unchanged(ctx, p, "iot_processor_script_overload_rejected_total{"+label+"}"))
}

func (j *job) metrics(ctx context.Context, t timeline, r report, p period) error {
	switch j.l.Name {
	case baseline, singleBaseline, density:
		if p.Name == "steady" {
			return errors.Join(j.p99(ctx, p), j.scriptBaseline(ctx, p))
		}
	case smallBaseline, columnSets:
		if p.Name == "steady" {
			return j.p99(ctx, p)
		}
	case scriptAlloc:
		if p.Name == "fault" {
			expr := `iot_scriptclient_pool_circuit_open{service="processor",pool="` + j.users["a"].Pool + `"}`
			return errors.Join(j.zero(ctx, p, expr), j.faultSamples(ctx, r, p))
		}
		if p.Name == "crash" {
			return j.crashSamples(t, r, p)
		}
	case scriptDown:
		if p.Name == "fault" {
			return j.downSamples(ctx, r, p)
		}
	case scriptSlow, scriptMedium, scriptTenant:
		return j.checkScriptCost(ctx, t, r, p)
	}
	return nil
}

func (j *job) checkScriptCost(ctx context.Context, t timeline, r report, p period) error {
	for _, action := range j.l.Actions {
		name, _, _ := strings.Cut(action.At, "+")
		if action.Fault == "busy" && name == p.Name {
			if err := j.cost(ctx, t, r, p, action.Cost); err != nil {
				return err
			}
		}
	}
	if j.l.Name == scriptTenant {
		return j.tenant(ctx, p)
	}
	if j.l.Name == scriptSlow && p.Name != "before" {
		return j.slowPressure(ctx, p)
	}
	return nil
}

func (j *job) evaluate(ctx context.Context, t timeline, rows []backlog, r report) error {
	var errs []error
	errs = append(errs, r.check(j.l, j.r.Events))
	if j.l.Name == density {
		errs = append(errs, j.densityMetrics(ctx, t))
	}
	if j.l.Name == outage || j.l.Name == columnSets {
		errs = append(errs, j.outageMetrics(ctx))
	}
	for _, p := range t.Phases {
		if !p.Measure {
			continue
		}
		if trackQueues(j.l.Name) && j.l.Name != reconnect {
			if err := j.r.queues(rows, p); err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", p.Name, err))
			}
		}
		errs = append(errs, j.scriptRate(r, p), j.metrics(ctx, t, r, p))
	}
	if j.l.Name == reconnect {
		start, err := t.at("steady+1m")
		if err != nil {
			return err
		}
		errs = append(errs, j.r.checkDrain(rows, start.UnixMilli(), r.LastUp))
	}
	return errors.Join(errs...)
}

func trackQueues(name string) bool {
	switch name {
	case baseline, singleBaseline, smallBaseline, density, reconnect, columnSets,
		scriptLoop, scriptAlloc, scriptDown, scriptSlow, scriptMedium:
		return true
	}
	return false
}

type loadMinute struct {
	Phase    string `json:"phase"`
	At       int64  `json:"start_ms"`
	Actual   int    `json:"uplink_actual"`
	Commands int    `json:"commands"`
}

// 按模拟器起始时刻划分完整的相对分钟，不能用稳态均值或只统计其中一段代替。steady 为零时按场景文件的时长。
func (r report) baselineLoad(rate int, steady time.Duration) error {
	required := 30
	switch r.Scenario {
	case outage:
		required = 45
	case columnSets:
		required = 75
	}
	if steady > 0 {
		required = int(steady / time.Minute)
	}
	if len(r.Minutes) != required {
		return invalid("应有 %d 个分钟窗口，实际 %d", required, len(r.Minutes))
	}
	for i, minute := range r.Minutes {
		phase := "steady"
		if r.Scenario == columnSets && i >= 30 {
			phase = "outage"
			if i >= 60 {
				phase = "catch-up"
			}
		}
		if minute.Phase != phase || minute.At <= 0 || i > 0 && minute.At-r.Minutes[i-1].At != 60000 {
			return invalid("第 %d 分钟记录不连续或不属于 %s", i+1, phase)
		}
		if minute.Actual < rate*60*99/100 || minute.Actual > rate*60*101/100 {
			return invalid("%s 第 %d 分钟发送 %d 条，目标每秒 %d 条", phase, i+1, minute.Actual, rate)
		}
	}
	return nil
}
