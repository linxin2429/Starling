package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/linxin2429/Starling/pkg/clock"
)

type monitor struct {
	prom, alerts string
	client       *http.Client
	clk          clock.Clock
}

func localMonitor(clk clock.Clock) (monitor, error) {
	prom, err := localURL("IOT_PROMETHEUS_PORT", 9090)
	if err != nil {
		return monitor{}, err
	}
	alerts, err := localURL("IOT_ALERTMANAGER_PORT", 9093)
	return monitor{prom, alerts, localClient(), clk}, err
}

func (m monitor) api(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader = http.NoBody
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("访问监控端点 %s: HTTP %d", req.URL.Path, resp.StatusCode)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out)
}

// 所有查询都应当聚合为一个有限数值。空样本、抓取失败、NaN 均不能当成零。
func (m monitor) query(ctx context.Context, expr string, at time.Time) (float64, error) {
	var response struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Value []json.RawMessage `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	params := url.Values{"query": {expr}}
	if !at.IsZero() {
		params.Set("time", at.UTC().Format(time.RFC3339Nano))
	}
	err := m.api(ctx, http.MethodGet, m.prom+"/api/v1/query?"+params.Encode(), nil, &response)
	if err != nil {
		return 0, err
	}
	v := response.Data.Result
	if response.Status != "success" || len(v) != 1 || len(v[0].Value) != 2 {
		return 0, invalid("指标缺失或未聚合 %s", expr)
	}
	var raw string
	if err := json.Unmarshal(v[0].Value[1], &raw); err != nil {
		return 0, err
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
		return 0, invalid("指标值无效 %s", expr)
	}
	return value, nil
}

func (m monitor) phase(ctx context.Context, p period, expr string) (float64, error) {
	if p.End <= p.Start {
		return 0, invalid("阶段区间无效")
	}
	window := strconv.FormatInt(p.End-p.Start, 10) + "ms"
	return m.query(ctx, strings.ReplaceAll(expr, "$window", window), time.UnixMilli(p.End))
}

func (m monitor) increase(ctx context.Context, p period, series string) (float64, error) {
	return m.phase(ctx, p, "sum(increase("+series+"[$window]))")
}

// 核对要求精确的整数次数。对运行中重启的副本逐序列处理计数器复位，避免 increase 的边界外推。
func (m monitor) degraded(ctx context.Context, start, end time.Time) (string, error) {
	var parts []string
	for _, cause := range []string{"scheduler", "quota", "product_config", "session_read"} {
		counter := `iot_processor_debounce_degraded_total{service="processor",cause="` + cause + `"}`
		value, err := m.delta(ctx, counter, start, end)
		if err != nil {
			return "", err
		}
		parts = append(parts, cause+"="+strconv.FormatInt(value, 10))
	}
	return strings.Join(parts, ","), nil
}

func (m monitor) delta(ctx context.Context, series string, start, end time.Time) (int64, error) {
	var response struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Metric struct {
					Instance string `json:"instance"`
				} `json:"metric"`
				Values [][]json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	window := end.Sub(start) + 30*time.Second
	params := url.Values{
		"query": {series + "[" + strconv.FormatInt(window.Milliseconds(), 10) + "ms]"},
		"time":  {end.UTC().Format(time.RFC3339Nano)},
	}
	err := m.api(ctx, http.MethodGet, m.prom+"/api/v1/query?"+params.Encode(), nil, &response)
	if err != nil {
		return 0, err
	}
	if response.Status != "success" || len(response.Data.Result) != 2 {
		return 0, invalid("未观察到两个 processor 副本的计数器 %s", series)
	}
	var sum int64
	var previous string
	for _, r := range response.Data.Result {
		if r.Metric.Instance == "" || r.Metric.Instance == previous {
			return 0, invalid("计数器实例缺失或重复 %s", series)
		}
		previous = r.Metric.Instance
		d, err := counterDelta(r.Values, start, end)
		if err != nil {
			return 0, err
		}
		sum += d
	}
	return sum, nil
}

func counterDelta(samples [][]json.RawMessage, start, end time.Time) (int64, error) {
	var total, prev int64
	var last time.Time
	var before, after bool
	for _, sample := range samples {
		if len(sample) != 2 {
			return 0, invalid("计数器样本格式错误")
		}
		at, err := strconv.ParseFloat(string(sample[0]), 64)
		if err != nil {
			return 0, err
		}
		v, err := strconv.ParseInt(strings.Trim(string(sample[1]), "\""), 10, 64)
		if err != nil || v < 0 {
			return 0, invalid("计数器未返回非负整数")
		}
		current := time.UnixMilli(int64(math.Round(at * 1000)))
		// 抓取周期 15 秒，容许一次处理副本重启造成的漏采和少量抓取偏移。
		if !last.IsZero() && (!current.After(last) || current.Sub(last) > 35*time.Second) {
			return 0, invalid("故障期间计数器抓取时间不连续")
		}
		last = current
		if !current.After(start) {
			before = true
		} else {
			after = true
			if v < prev {
				prev = 0
			}
			total += v - prev
		}
		prev = v
	}
	if !before || !after || last.After(end) || end.Sub(last) > 20*time.Second {
		return 0, invalid("计数器样本缺少故障前或故障后的读数")
	}
	return total, nil
}

type matcher struct {
	Name  string `json:"name"`
	Value string `json:"value"`
	Regex bool   `json:"isRegex"`
	Equal bool   `json:"isEqual"`
}

// silence 逐条返回本次新建的 ID。第二条失败时也要回收第一条。最迟两小时自动失效。
func (m monitor) silence(ctx context.Context, runID string) ([]string, error) {
	now := m.clk.Now().UTC()
	var ids []string
	for _, match := range [][]matcher{
		{{Name: "alertname", Value: "IotCommandReplyUnmatchedSpike", Equal: true}},
		{
			{Name: "alertname", Value: "IotMqStreamBufferLow", Equal: true},
			{Name: "stream", Value: "AUDIT", Equal: true},
		},
	} {
		body := map[string]any{
			"matchers": match, "startsAt": now, "endsAt": now.Add(2 * time.Hour),
			"createdBy": "starling-load", "comment": "本机 SIM-6 " + runID,
		}
		var result struct {
			ID string `json:"silenceID"`
		}
		if err := m.api(ctx, http.MethodPost, m.alerts+"/api/v2/silences", body, &result); err != nil {
			return ids, err
		}
		if result.ID == "" || strings.ContainsAny(result.ID, "/?#.") {
			return ids, errors.New("静默规则 ID 无效")
		}
		ids = append(ids, result.ID)
	}
	return ids, nil
}

func (m monitor) unsilence(ctx context.Context, ids []string) error {
	errs := make([]error, 0, len(ids))
	for _, id := range ids {
		errs = append(errs, m.api(ctx, http.MethodDelete, m.alerts+"/api/v2/silence/"+id, nil, nil))
	}
	return errors.Join(errs...)
}

type targetGroup struct {
	Targets []string          `yaml:"targets"`
	Labels  map[string]string `yaml:"labels"`
}

func (l *layout) targets() ([]targetGroup, error) {
	p, err := port("IOT_LOAD_SIMULATOR_PORT", 19120)
	if err != nil {
		return nil, err
	}
	groups := make([]targetGroup, 1, 2)
	groups[0] = targetGroup{[]string{net.JoinHostPort(l.gateway, p)}, map[string]string{"service": "simulator"}}
	if l.Name == smoke {
		return groups, nil
	}
	g := targetGroup{Labels: map[string]string{"service": "connector"}}
	for i := range 4 {
		p, err := port(fmt.Sprintf("IOT_LOAD_CONNECTOR%d_ADMIN_PORT", i+1), 19121+i)
		if err != nil {
			return nil, err
		}
		g.Targets = append(g.Targets, net.JoinHostPort(l.gateway, p))
	}
	return append(groups, g), nil
}

func (l *layout) discovery() (string, error) {
	groups, err := l.targets()
	if err != nil {
		return "", err
	}
	contents, err := yaml.Marshal(groups)
	if err != nil {
		return "", err
	}
	path := filepath.Join(l.root, "deploy", "observability", "prometheus", "file_sd", "load-test.local.yaml")
	// Prometheus 以非根用户运行，发现文件只含本机端口，必须允许容器只读挂载后读取。
	f, err := os.OpenFile(filepath.Clean(path), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	_, err = f.Write(contents)
	if err := errors.Join(err, f.Chmod(0o644), f.Close()); err != nil {
		return "", errors.Join(err, os.Remove(path))
	}
	return path, nil
}

// QueryMetric 按指定时刻获取本机 Prometheus 的单个有限数值，零时刻表示最新样本。
func QueryMetric(ctx context.Context, expr string, at time.Time) (float64, error) {
	m, err := localMonitor(clock.Real())
	if err != nil {
		return 0, err
	}
	defer m.client.CloseIdleConnections()
	return m.query(ctx, expr, at)
}
