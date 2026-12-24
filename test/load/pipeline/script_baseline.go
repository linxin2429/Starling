package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const (
	scriptFailures   = "iot_script_exec_failures_total"
	scriptRejections = "iot_script_rejections_total"
	scriptOpened     = "iot_script_circuit_open_total"
	scriptExecutions = "iot_script_exec_duration_seconds_count"
)

type scriptSeries struct {
	Metric struct {
		Name     string `json:"__name__"`
		Instance string `json:"instance"`
		Pool     string `json:"pool"`
		Reason   string `json:"reason"`
	} `json:"metric"`
	Values [][]json.RawMessage `json:"values"`
}

// scriptBaseline 核对 G10。基线有两池各两个副本，租户可以恰好全部路由到同一个池。
// 取真实抓取点包围稳态，避免 increase 忽略首尾两次抓取之间发生的失败。
func (j *job) scriptBaseline(ctx context.Context, p period) error {
	if p.End <= p.Start {
		return invalid("script 稳态区间无效")
	}
	const selector = `{job="script",__name__=~"` + scriptFailures + "|" + scriptRejections + "|" +
		scriptOpened + "|" + scriptExecutions + `"}`
	var response struct {
		Status string `json:"status"`
		Data   struct {
			Type   string         `json:"resultType"`
			Result []scriptSeries `json:"result"`
		} `json:"data"`
	}
	params := url.Values{
		"query": {selector + "[" + strconv.FormatInt(p.End-p.Start+60000, 10) + "ms]"},
		"time":  {time.UnixMilli(p.End + 30000).UTC().Format(time.RFC3339Nano)},
	}
	path := j.monitor.prom + "/api/v1/query?" + params.Encode()
	if err := j.monitor.api(ctx, http.MethodGet, path, nil, &response); err != nil {
		return err
	}
	if response.Status != "success" || response.Data.Type != "matrix" {
		return invalid("无法读取 script 稳态计数器矩阵")
	}
	return j.r.checkScriptBaseline(p, response.Data.Result)
}

func (r *record) checkScriptBaseline(p period, rows []scriptSeries) error {
	totals := map[string]int64{}
	if err := scriptTotals(p, rows, totals); err != nil {
		return err
	}
	var errs []error
	for _, metric := range []string{"executions", "timeout", "batch_budget", "rejections", "circuit_open"} {
		n := totals[metric]
		r.observe(p.Name+".script_"+metric, float64(n))
		if metric != "executions" && n > 0 {
			errs = append(errs, failed("script 稳态 %s 增长 %d", metric, n))
		}
	}
	// 全部请求均被拒绝时已有明确的失败证据。只有各项为零时才须排除没有负载。
	if len(errs) == 0 && totals["executions"] == 0 {
		return invalid("script 稳态没有执行样本")
	}
	return errors.Join(errs...)
}

func scriptTotals(p period, rows []scriptSeries, totals map[string]int64) error {
	// 服务启动时已预置这些固定标签。任何一条缺失都不能视为计数为零。
	required := map[string]string{
		scriptFailures + "/timeout": "timeout", scriptFailures + "/batch_budget": "batch_budget",
		scriptRejections + "/circuit_open": "rejections", scriptRejections + "/compile_failed": "rejections",
		scriptRejections + "/tenant_busy": "rejections", scriptRejections + "/overloaded": "rejections",
		scriptOpened + "/": "circuit_open", scriptExecutions + "/": "executions",
	}
	instances := map[string]string{}
	pools := map[string]int{}
	seen := map[[2]string]bool{}
	for _, row := range rows {
		m := row.Metric
		key := m.Name + "/" + m.Reason
		metric, ok := required[key]
		if !ok && m.Name == scriptFailures {
			continue
		}
		pair := [2]string{m.Instance, key}
		if !ok || m.Instance == "" || seen[pair] {
			return invalid("script 稳态指标标签异常或重复 %s %s", m.Instance, key)
		}
		seen[pair] = true
		if pool, exists := instances[m.Instance]; !exists {
			instances[m.Instance] = m.Pool
			pools[m.Pool]++
		} else if pool != m.Pool {
			return invalid("script 实例 %s 的池名不一致", m.Instance)
		}
		delta, err := row.delta(p)
		if err != nil {
			return fmt.Errorf("script %s %s: %w", m.Instance, key, err)
		}
		totals[metric] += delta
	}
	if len(instances) != 4 || pools["p0"] != 2 || pools["p1"] != 2 || len(seen) != 4*len(required) {
		return invalid("script 稳态缺少两池各两个副本的完整计数器")
	}
	return nil
}

// 只计入稳态开始前最后一个点到结束后第一个点。15 秒抓取允许少量偏移。
// 与故障场景不同，稳态不预期进程重启，计数器复位或漏采时无法证明零增长。
func (s scriptSeries) delta(p period) (int64, error) {
	var start, last time.Time
	var first, prev int64
	for _, row := range s.Values {
		var ts float64
		var value string
		if len(row) != 2 || json.Unmarshal(row[0], &ts) != nil || json.Unmarshal(row[1], &value) != nil {
			return 0, invalid("计数器样本格式错误")
		}
		at := time.UnixMilli(int64(math.Round(ts * 1000)))
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil || n < 0 || !last.IsZero() && !at.After(last) {
			return 0, invalid("计数器无效或时间乱序")
		}
		if at.UnixMilli() <= p.Start {
			start, first = at, n
		} else if start.IsZero() || at.Sub(last) > 20*time.Second || n < prev {
			return 0, invalid("稳态计数器缺样或复位")
		}
		if at.UnixMilli() >= p.End {
			return n - first, nil
		}
		last, prev = at, n
	}
	return 0, invalid("计数器未覆盖稳态结束")
}
