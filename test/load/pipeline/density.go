package pipeline

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"
)

func (r report) checkDensity(l *layout) error {
	if r.Devices != 100000 || r.Connected != r.Devices {
		return invalid("单节点应保持十万台设备在线，实际 %d/%d", r.Connected, r.Devices)
	}
	if err := r.baselineLoad(10000, 0); err != nil {
		return err
	}
	// 此处仅验证发压端调度。实际成功量由 simulator verify downlink 逐指令核对后判定。
	for i, minute := range r.Minutes {
		if minute.Commands < 5940 || minute.Commands > 6060 {
			return invalid("稳态第 %d 分钟发起 %d 次指令请求，目标每秒 100 次", i+1, minute.Commands)
		}
	}
	return r.densityRequests(l)
}

func (r report) densityRequests(l *layout) error {
	// 每台 10 秒一条，30 分钟共 180 条，属性、事件和批量请求合计占 97%。
	for _, group := range l.Groups {
		g, err := r.group("steady", group.Name)
		if err != nil {
			return err
		}
		if g.Acked != g.Sent || g.Expected > g.Acked || g.OK != g.Expected {
			return failed("稳态 %s 已提交 %d/%d，系统应答成功 %d/%d",
				group.Name, g.Acked, g.Sent, g.OK, g.Expected)
		}
		want := int64(group.Count) * 180 * 97 / 100
		if g.OK < want*99/100 || g.OK > want*101/100 {
			return invalid("稳态 %s 收到系统成功应答 %d 条，目标 %d 条", group.Name, g.OK, want)
		}
	}
	return nil
}

func (j *job) densityReplies(r report) (int64, error) {
	var verified struct {
		Minutes []struct {
			StartMS   int64 `json:"start_ms"`
			Succeeded int64 `json:"succeeded"`
			Replied   int64 `json:"replied"`
		} `json:"command_minutes"`
	}
	if err := readJSON(filepath.Join(j.l.runDir, "verify-downlink.json"), &verified); err != nil {
		return 0, err
	}
	if len(verified.Minutes) != 30 || len(r.Minutes) != 30 {
		return 0, invalid("缺少 30 个下行核对窗口")
	}
	var replies int64
	for i, m := range verified.Minutes {
		if m.StartMS != r.Minutes[i].At || m.Succeeded < 5940 || m.Succeeded > 6060 || m.Replied < 0 {
			return 0, invalid("稳态第 %d 分钟的下行归档核对结果无效", i+1)
		}
		replies += m.Replied
	}
	const target = 100 * 30 * 60
	if replies < target*99/100 || replies > target*101/100 {
		return 0, invalid("稳态设备实际回复 %d 条成功指令，目标 %d 条", replies, target)
	}
	return replies, nil
}

// 真实指令应答会抵扣计划中的补发回复，不进入分组提交计数。只加回设备实际回复且归档成功的指令。
func (j *job) densityThroughput(r report) error {
	replies, err := j.densityReplies(r)
	if err != nil {
		return err
	}
	var committed, requests int64
	for _, group := range j.l.Groups {
		g, err := r.group("steady", group.Name)
		if err != nil {
			return err
		}
		committed += g.Acked
		requests += g.OK
	}
	actual := committed + replies
	j.r.observe("steady.committed_uplinks", float64(actual))
	j.r.observe("steady.successful_system_replies", float64(requests))
	j.r.observe("steady.command_replies", float64(replies))
	const target = 10000 * 30 * 60
	if actual < target*99/100 || actual > target*101/100 ||
		requests*10000 < actual*97*99 || requests*10000 > actual*97*101 {
		return invalid("稳态实际提交上行 %d 条，其中成功应答请求 %d 条", actual, requests)
	}
	return nil
}

// 只查询接入流量的第一个实例，其他三个回收候选节点不能补齐其连接或提交样本。
func (j *job) densityMetrics(ctx context.Context, t timeline) error {
	p, err := t.phase("steady")
	if err != nil || !p.Measure || p.End-p.Start != (30*time.Minute).Milliseconds() {
		return invalid("单节点场景缺少完整的 30 分钟稳态")
	}
	targets, err := j.l.targets()
	if err != nil {
		return err
	}
	label := fmt.Sprintf(`{job="iot-services",service="connector",instance=%q}`, targets[1].Targets[0])
	count := "iot_connector_connections" + label + "[$window]"
	commit := "iot_connector_uplink_commit_duration_seconds_bucket" + label + "[$window]"
	var errs []error
	for _, metric := range []struct{ name, expr string }{
		{"samples", "count_over_time(" + count + ")"},
		{"connections_min", "min_over_time(" + count + ")"},
		{"connections_max", "max_over_time(" + count + ")"},
		{"rss_peak_bytes", "max_over_time(process_resident_memory_bytes" + label + "[$window])"},
		{"commit_p99_seconds", "histogram_quantile(0.99,sum by(le)(increase(" + commit + ")))"},
	} {
		v, err := j.monitor.phase(ctx, p, metric.expr)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		j.r.observe("steady.connector_"+metric.name, v)
		errs = append(errs, checkDensityMetric(metric.name, v))
	}
	return errors.Join(errs...)
}

func checkDensityMetric(name string, v float64) error {
	switch name {
	case "samples":
		// 15 秒抓取一次，首尾恰逢抓取时间时容许一个样本的边界偏差。
		if v < 119 {
			return invalid("稳态连接数只抓取了 %.0f 个样本", v)
		}
	case "connections_min", "connections_max":
		if v != 100000 {
			return failed("稳态单节点连接数 %s 为 %.0f，应为 100000", name, v)
		}
	case "rss_peak_bytes":
		if v <= 0 || v > 3<<30 {
			return failed("稳态单节点 RSS 峰值 %.0f 字节不在 3 GiB 预算内", v)
		}
	case "commit_p99_seconds":
		if v >= 0.1 {
			return failed("稳态单节点接入提交 P99 为 %.3fs，应小于 0.1s", v)
		}
	}
	return nil
}
