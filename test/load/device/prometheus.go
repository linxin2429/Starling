package device

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

type deviceMetrics struct {
	Replicas      float64 `json:"replicas"`
	EmptyAcquires float64 `json:"empty_acquires"`
	WaitSeconds   float64 `json:"empty_acquire_wait_seconds"`
	MeanWaitMS    float64 `json:"mean_wait_ms"`
	StatusP99MS   float64 `json:"status_handler_p99_ms"`
}

// 每个副本先计算 counter 的增量，再按成功等待次数加权。无等待样本且总等待为零时，平均等待为零。
func (d *deviceMetrics) measure(ctx context.Context, c *http.Client, base string, at time.Time) error {
	const (
		business = `{service="device",pool="postgres"}`
		status   = `{service="device",consumer="device-status"}`
	)
	window := "[" + stormWindow.String() + "]"
	for _, metric := range []struct {
		name  string
		expr  string
		value *float64
	}{
		{"业务池副本", "count(iot_db_pool_max_conns" + business + ")", &d.Replicas},
		{"等待次数", "sum(increase(iot_db_pool_empty_acquires_total" + business + window + "))", &d.EmptyAcquires},
		{"等待耗时", "sum(increase(iot_db_pool_empty_acquire_wait_seconds_total" +
			business + window + "))", &d.WaitSeconds},
		{"单条耗时 P99", "histogram_quantile(0.99, sum by (le) (increase(iot_mq_handler_duration_seconds_bucket" +
			status + window + "))) * 1000", &d.StatusP99MS},
	} {
		v, err := promValue(ctx, c, base, metric.expr, at)
		if err != nil {
			return fmt.Errorf("读取%s: %w", metric.name, err)
		}
		*metric.value = v
	}
	if d.Replicas != 2 {
		return fmt.Errorf("预期两个设备副本，实际 %.0f 个", d.Replicas)
	}
	if d.EmptyAcquires != 0 {
		d.MeanWaitMS = 1000 * d.WaitSeconds / d.EmptyAcquires
	} else if d.WaitSeconds != 0 {
		return errors.New("业务池有等待时间但没有等待次数")
	}
	if d.MeanWaitMS >= 20 {
		return fmt.Errorf("设备业务池平均等待 %.3f ms，须低于 20 ms", d.MeanWaitMS)
	}
	return nil
}

// promValue 只接受单值瞬时向量。缺样、NaN 和无穷值都无法作为通过依据。
func promValue(ctx context.Context, c *http.Client, base, expr string, at time.Time) (float64, error) {
	q := url.Values{"query": {expr}, "time": {at.UTC().Format(time.RFC3339Nano)}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/v1/query?"+q.Encode(), http.NoBody)
	if err != nil {
		return 0, fmt.Errorf("构造 Prometheus 查询: %w", err)
	}
	res, err := c.Do(req)
	if err != nil {
		return 0, fmt.Errorf("执行 Prometheus 查询: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("监控查询返回 HTTP %d", res.StatusCode)
	}
	var reply struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Value []any `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.UnmarshalRead(io.LimitReader(res.Body, 1<<20), &reply); err != nil {
		return 0, fmt.Errorf("解析 Prometheus 响应: %w", err)
	}
	rows := reply.Data.Result
	if reply.Status != "success" || len(rows) != 1 || len(rows[0].Value) != 2 {
		return 0, errors.New("监控响应缺少唯一指标值")
	}
	s, _ := rows[0].Value[1].(string)
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0, errors.New("监控指标不是有效的非负数")
	}
	return v, nil
}
