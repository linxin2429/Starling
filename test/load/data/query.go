package data

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"time"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/test/load/pipeline"
)

const (
	latest          = "latest"
	raw             = "raw"
	aggregate       = "aggregate"
	pressure        = "pressure"
	pressureDevices = 100
)

type samplePool struct {
	product string
	devices []string
}

func catalogs(products []pipeline.Product) (map[string]*samplePool, map[string]*samplePool, error) {
	byTenant := map[string]*samplePool{}
	byID := map[string]*samplePool{}
	for _, product := range products {
		if product.Alias != "json16" {
			continue
		}
		if _, err := idgen.Parse(product.ID); err != nil || byTenant[product.Tenant] != nil || byID[product.ID] != nil {
			return nil, nil, errors.New("重复或非法的 json16 产品")
		}
		p := &samplePool{product: product.ID}
		byID[product.ID], byTenant[product.Tenant] = p, p
	}
	return byTenant, byID, nil
}

// selectDevices 只解码身份字段，不保留设备凭据。
func selectDevices(input io.Reader, products []pipeline.Product, limit int) (map[string]*samplePool, error) {
	byTenant, byID, err := catalogs(products)
	if err != nil {
		return nil, err
	}
	if len(byTenant) != 2 || limit < pressureDevices {
		return nil, errors.New("双租户基线或设备样本数量不正确")
	}
	sc := bufio.NewScanner(input)
	seen := map[string]bool{}
	for sc.Scan() {
		var row struct {
			Product string `json:"product_id"`
			Device  string `json:"device_id"`
		}
		if json.Unmarshal(sc.Bytes(), &row) != nil {
			return nil, errors.New("解析设备 ID 失败")
		}
		p := byID[row.Product]
		if p == nil || len(p.devices) >= limit {
			continue
		}
		if _, err := idgen.Parse(row.Device); err != nil || seen[row.Device] {
			return nil, errors.New("设备编号非法或重复")
		}
		seen[row.Device] = true
		p.devices = append(p.devices, "devices/"+row.Device)
		if len(seen) == 2*limit {
			break
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(seen) != 2*limit {
		return nil, errors.New("设备样本不足")
	}
	return byTenant, nil
}

func (p *samplePool) path(kind string, end time.Time, index int) string {
	device := p.devices[index%len(p.devices)]
	if kind == latest {
		return device + "/latestProperties"
	}
	if kind == raw {
		q := bounds(end, 24*time.Hour)
		q.Set("pageSize", "100")
		q.Set("propertyIds", "v1")
		return device + "/propertyRecords?" + q.Encode()
	}
	q := bounds(end, 7*24*time.Hour)
	q.Set("devices", device)
	q.Set("propertyPaths", "v1")
	q.Set("functions", "AGGREGATE_FUNCTION_AVG")
	q.Set("interval", "3600s")
	if kind == pressure {
		// 100 台 × 10 属性 × 10 函数 × 4 个窗口，未超出 50000 个点的查询预算。
		const step = 7 * 24 * time.Hour
		q = bounds(end, 21*24*time.Hour)
		// 将起点放到三个已结束窗口之前，另含当前窗口，结束时刻不前移到未来。
		q.Set("startTime", utc(time.UnixMilli((end.UnixMilli()/step.Milliseconds()-3)*step.Milliseconds())))
		q.Set("interval", "604800s")
		for i := range pressureDevices {
			q.Add("devices", p.devices[(index+i)%len(p.devices)])
		}
		for i := 1; i <= 10; i++ {
			q.Add("propertyPaths", "v"+strconv.Itoa(i))
			q.Add("functions", datav1.AggregateFunction(i).String())
		}
	}
	return "products/" + p.product + "/propertyRecords:aggregate?" + q.Encode()
}

type reader struct {
	clk     clock.Clock
	gateway endpoint
	token   string
	pool    *samplePool
	start   time.Time
}

func (r reader) read(ctx context.Context, kind string, index int) error {
	end := r.clk.Now().UTC().Truncate(time.Millisecond)
	path := r.pool.path(kind, end, index)
	device := r.pool.devices[index%len(r.pool.devices)]
	switch kind {
	case latest:
		var out datav1.LatestProperties
		if err := r.gateway.call(ctx, r.token, http.MethodGet, path, nil, &out); err != nil {
			return err
		}
		if !validLatest(&out, path, r.start) {
			return errors.New("最新值不完整或没有本轮上报的 v1")
		}
	case raw:
		var out datav1.ListPropertyRecordsResponse
		if err := r.gateway.call(ctx, r.token, http.MethodGet, path, nil, &out); err != nil {
			return err
		}
		if !validRaw(out.GetPropertyRecords(), r.start, end) {
			return errors.New("24 小时原始数据没有本轮上报的 v1")
		}
	case aggregate:
		var out datav1.AggregatePropertyRecordsResponse
		if err := r.gateway.call(ctx, r.token, http.MethodGet, path, nil, &out); err != nil {
			return err
		}
		if len(out.GetSeries()) != 1 || !validAggregate(out.GetSeries()[0], device, r.start, end) {
			return errors.New("7 天聚合未返回目标设备的有效 v1 平均值")
		}
	case pressure:
		return r.gateway.call(ctx, r.token, http.MethodGet, path, nil, nil)
	default:
		return errors.New("查询类型无效")
	}
	return nil
}

func validLatest(out *datav1.LatestProperties, name string, start time.Time) bool {
	return !out.GetIncomplete() && out.GetName() == name &&
		slices.ContainsFunc(out.GetSamples(), func(v *datav1.PropertySample) bool {
			return v.GetPropertyId() == "v1" && v.GetTs() >= start.UnixMilli() && v.GetValue().GetValue() != nil
		})
}

func validRaw(items []*datav1.PropertyRecord, start, end time.Time) bool {
	return len(items) > 0 && items[0].GetTs() >= start.UnixMilli() && items[0].GetTs() < end.UnixMilli() &&
		items[0].GetValues()["v1"].GetValue() != nil
}

// 按 UTC 自然小时校验聚合窗口。即使序列存在，空窗口也不能作为有效的时延样本。
func validAggregate(series *datav1.PropertySeries, device string, start, end time.Time) bool {
	if series.GetDevice() != device || series.GetPropertyPath() != "v1" ||
		series.GetAggregateFunction() != datav1.AggregateFunction_AGGREGATE_FUNCTION_AVG {
		return false
	}
	return slices.ContainsFunc(series.GetWindows(), func(w *datav1.PropertyWindow) bool {
		_, ok := w.GetValue().GetValue().(*datav1.PropertyValue_DoubleValue)
		return ok && w.GetTs() >= start.Truncate(time.Hour).UnixMilli() && w.GetTs() < end.UnixMilli()
	})
}

func (r reader) sample(ctx context.Context, kind string, until time.Time) ([]time.Duration, error) {
	var latencies []time.Duration
	for i := 0; r.clk.Now().Before(until); i++ {
		start := r.clk.Now()
		if err := r.read(ctx, kind, i); err != nil {
			return nil, fmt.Errorf("%s 第 %d 个请求: %w", kind, i+1, err)
		}
		latencies = append(latencies, r.clk.Since(start))
		if err := waitUntil(ctx, r.clk, start.Add(250*time.Millisecond)); err != nil {
			return nil, err
		}
	}
	return latencies, nil
}

type saturation struct {
	Requests, Timeouts, Limited      int
	ServerTimeouts, ServerRejections float64
}

func (s *saturation) merge(other saturation) {
	s.Requests += other.Requests
	s.Timeouts += other.Timeouts
	s.Limited += other.Limited
}

func (s *saturation) record(err error) error {
	s.Requests++
	if err == nil {
		return nil
	}
	status, ok := errors.AsType[*responseError](err)
	if !ok {
		return err
	}
	switch status.Reason {
	case errorx.ReasonTimeout:
		s.Timeouts++
	case errorx.ReasonRateLimited:
		s.Limited++
	default:
		return err
	}
	return nil
}

func (r reader) stress(ctx context.Context, worker int, start, end time.Time, minutes []saturation) error {
	for i := 0; r.clk.Now().Before(end); i++ {
		begin := r.clk.Now()
		n := min(int(begin.Sub(start)/time.Minute), len(minutes)-1)
		if err := minutes[n].record(r.read(ctx, pressure, worker*pressureDevices+i)); err != nil {
			return fmt.Errorf("十属性并发聚合: %w", err)
		}
		if err := waitUntil(ctx, r.clk, begin.Add(500*time.Millisecond)); err != nil {
			return err
		}
	}
	return nil
}
