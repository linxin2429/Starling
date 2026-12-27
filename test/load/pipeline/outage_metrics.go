package pipeline

import (
	"context"
	"encoding/json"
	"maps"
	"math"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"time"
)

const (
	processStart      = "process_start_time_seconds"
	writerStateMetric = "iot_data_tdengine_circuit_state"
	pauseMetric       = "iot_mq_consumer_paused"
	handledMetric     = "iot_mq_messages_handled_total"
	retryMetric       = "iot_mq_redelivered_messages_total"
)

type writerMetric struct {
	Name     string `json:"__name__"`
	Instance string `json:"instance"`
	Consumer string `json:"consumer,omitempty"`
	Result   string `json:"result,omitempty"`
}

type writerSeries struct {
	Metric writerMetric         `json:"metric"`
	Values [][2]json.RawMessage `json:"values"`
}

type writerTable map[writerMetric]map[int64]float64

// 原始矩阵保留真实抓取时间，不能用 PromQL 回看或取整外推补齐缺样。
// 窗口两端各多取 30s，按实例选注入前最后一次与截止后第一次抓取。
func (j *job) writerMetrics(ctx context.Context, p period, resume time.Time, counts map[string]retryCount) error {
	const writers = `consumer=~"data-writer-(tdengine|cmdlog|trace)|data-dom-tsl"`
	var all []writerSeries
	for _, selector := range []string{
		`{service="data-writer",__name__=~"up|process_start_time_seconds|iot_data_tdengine_circuit_state"}`,
		`{service="data-writer",` + writers + `,__name__=~"iot_mq_consumer_paused|iot_mq_redelivered_messages_total"}`,
		`iot_mq_messages_handled_total{service="data-writer",` + writers + `,result=~"nak|term|dlq"}`,
	} {
		var response struct {
			Status string `json:"status"`
			Data   struct {
				Type   string         `json:"resultType"`
				Result []writerSeries `json:"result"`
			} `json:"data"`
		}
		params := url.Values{
			"query": {selector + "[" + strconv.FormatInt(p.End-p.Start+60000, 10) + "ms]"},
			"time":  {time.UnixMilli(p.End + 30000).UTC().Format(time.RFC3339Nano)},
		}
		endpoint := j.monitor.prom + "/api/v1/query?" + params.Encode()
		if err := j.monitor.api(ctx, http.MethodGet, endpoint, nil, &response); err != nil {
			return err
		}
		if response.Status != "success" || response.Data.Type != "matrix" {
			return invalid("无法读取 data-writer 抓取矩阵")
		}
		all = append(all, response.Data.Result...)
	}
	if err := writeJSON(filepath.Join(j.l.runDir, "writer-metrics.json"), all); err != nil {
		return err
	}
	table, err := writerSamples(all)
	if err != nil {
		return err
	}
	return table.validate(p, resume.UnixMilli(), counts)
}

func writerSamples(all []writerSeries) (writerTable, error) {
	table := writerTable{}
	for _, s := range all {
		k := s.Metric
		if k.Instance == "" || table[k] != nil || len(s.Values) == 0 {
			return nil, invalid("data-writer 抓取实例缺失、重复或没有样本")
		}
		samples := map[int64]float64{}
		var previous int64
		for _, row := range s.Values {
			var at float64
			var raw string
			if json.Unmarshal(row[0], &at) != nil || json.Unmarshal(row[1], &raw) != nil {
				return nil, invalid("无法解析 data-writer 样本")
			}
			ms := int64(math.Round(at * 1000))
			value, err := strconv.ParseFloat(raw, 64)
			if ms <= previous || err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
				return nil, invalid("data-writer 样本时间乱序或值无效")
			}
			samples[ms] = value
			previous = ms
		}
		table[k] = samples
	}
	return table, nil
}

func (t writerTable) validate(p period, resume int64, counts map[string]retryCount) error {
	instances, err := t.instances()
	if err != nil {
		return err
	}
	actual := map[string]retryCount{}
	for _, instance := range instances {
		times, err := t.frames(instance, p)
		if err != nil {
			return err
		}
		if err := t.gates(instance, times, p, resume); err != nil {
			return err
		}
		if err := t.counters(instance, times, p.Start, resume, actual); err != nil {
			return err
		}
	}
	for name, expected := range counts {
		got := actual[name]
		if got.NAK != expected.NAK || got.ACK != expected.ACK {
			return failed("%s NAK/重投计数 %d/%d 与 JetStream 逐消息证据 %d/%d 不一致",
				name, got.NAK, got.ACK, expected.NAK, expected.ACK)
		}
	}
	return nil
}

func (t writerTable) instances() ([]string, error) {
	instances := map[string]bool{}
	pauses := map[string]int{}
	for k := range t {
		switch k.Name {
		case "up":
			instances[k.Instance] = true
		case pauseMetric:
			pauses[k.Consumer]++
		}
	}
	// 指令、模型发布各由独立的选主任务拉取。其他两个消费者常驻两进程。
	if len(instances) != 2 || pauses[tdWriter] != 2 || pauses[traceWriter] != 2 ||
		pauses[cmdWriter] != 1 || pauses[tslWriter] != 1 {
		return nil, invalid("未持续观察到两个 writer 及四个消费者的暂停门")
	}
	for k := range t {
		if !instances[k.Instance] {
			return nil, invalid("实例身份变化，缺少匹配的 up 指标")
		}
	}
	return slices.Sorted(maps.Keys(instances)), nil
}

func (t writerTable) counters(
	instance string, times []int64, freeze, resume int64, actual map[string]retryCount,
) error {
	for key, points := range t {
		if key.Instance != instance || key.Name != handledMetric && key.Name != retryMetric {
			continue
		}
		if err := t.align(key, points, times[0]); err != nil {
			return err
		}
		delta, err := writerCounterDelta(key, points, times, freeze, resume)
		if err != nil {
			return err
		}
		n := actual[key.Consumer]
		switch {
		case key.Name == retryMetric:
			n.ACK += delta
		case key.Result == "nak":
			n.NAK += delta
		case delta > 0:
			return failed("%s %s 计数增加 %d", key.Consumer, key.Result, delta)
		}
		actual[key.Consumer] = n
	}
	return nil
}

// 一条计数序列若在基线前已经存在，就必须同时存在于基线帧。单独缺失的 up 样本不能用别的时间点代替。
func (t writerTable) align(key writerMetric, points map[int64]float64, base int64) error {
	up := t[writerMetric{Name: "up", Instance: key.Instance}]
	for at := range points {
		if _, ok := up[at]; !ok {
			return invalid("%s 计数器无法匹配抓取时间", key.Consumer)
		}
		if _, ok := points[base]; at < base && !ok {
			return invalid("%s 缺少计数器基线", key.Consumer)
		}
	}
	return nil
}

func (t writerTable) frames(instance string, p period) ([]int64, error) {
	up := t[writerMetric{Name: "up", Instance: instance}]
	times := slices.Sorted(maps.Keys(up))
	for len(times) > 1 && times[1] < p.Start {
		times = times[1:]
	}
	for len(times) > 1 && times[len(times)-2] >= p.End {
		times = times[:len(times)-1]
	}
	if len(times) < 2 || times[0] >= p.Start || times[len(times)-1] < p.End {
		return nil, invalid("写入指标未包围完整注入和恢复窗口")
	}
	started := t[writerMetric{Name: processStart, Instance: instance}]
	for i, at := range times {
		if up[at] != 1 || i > 0 && at-times[i-1] > 20000 || started[at] <= 0 || started[at] != started[times[0]] {
			return nil, invalid("data-writer 抓取中断、实例重启或 15 秒采样缺失")
		}
	}
	return times, nil
}

func (t writerTable) gates(instance string, times []int64, p period, resume int64) error {
	circuit := t[writerMetric{Name: writerStateMetric, Instance: instance}]
	var opened bool
	for i, at := range times {
		state, ok := circuit[at]
		if !ok || (state != 0 && state != 1 && state != 2) {
			return invalid("TDengine 熔断样本缺失或无效")
		}
		if (i == 0 || at >= p.End) && state != 0 {
			return failed("写入熔断在注入前或恢复结束时未关闭")
		}
		if at < resume {
			opened = opened || state == 2
			if (opened || at >= p.Start+60000) && state != 2 {
				return failed("停机期间写入副本未保持开路")
			}
		}
		if err := t.pauseMatches(instance, at, state); err != nil {
			return err
		}
	}
	return nil
}

func (t writerTable) pauseMatches(instance string, at int64, state float64) error {
	for key, points := range t {
		if key.Instance != instance || key.Name != pauseMetric {
			continue
		}
		paused, ok := points[at]
		if !ok || paused != 0 && paused != 1 {
			return invalid("%s 暂停指标缺失", key.Consumer)
		}
		if (state == 2) != (paused == 1) {
			return failed("%s 暂停状态与 TDengine 熔断不一致", key.Consumer)
		}
	}
	return nil
}

// 动态计数器允许在首次 NAK 或首次重投时才出现，第一个非零样本也必须全额计入。
// 创建后缺样、复位以及恢复前任何重投均不接受。
func writerCounterDelta(key writerMetric, points map[int64]float64, times []int64, freeze, resume int64) (int, error) {
	var first, last float64
	var seen bool
	for i, at := range times {
		value, ok := points[at]
		if !ok && !seen {
			continue
		}
		if !ok || value < last || value != math.Trunc(value) || value > 1<<53 {
			return 0, invalid("%s 计数器缺样、复位或无效", key.Consumer)
		}
		if i == 0 {
			first = value
		} else if value > last {
			if key.Name == retryMetric && at < resume {
				return 0, failed("%s 在恢复前已重投", key.Consumer)
			}
			if key.Result == "nak" && at > freeze+90000 {
				return 0, failed("%s 在开路稳定后仍 NAK", key.Consumer)
			}
		}
		last = value
		seen = true
	}
	return int(last - first), nil
}
