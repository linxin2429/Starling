package push

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

// report 只保留聚合值，不持久化用户、设备、mid、令牌或服务凭据。
type report struct {
	Mode                                                  string
	Pages                                                 int
	Samples, Missing                                      int64
	EndToEndMS                                            float64
	DeliveryMS                                            float64
	MaxReconnectMS                                        int64
	Restored                                              int
	Property, Status, Command                             int64
	Refreshes                                             int64
	BaselineErrors                                        int64
	SlowNotices                                           int
	SlowCloses, HeartbeatCloses, Expired, UpstreamDropped float64
	PeakResident                                          float64
	KillDisconnectMS, PauseDisconnectMS                   int64
	Revoked                                               int
	MaxRevokeMS                                           int64
}

func (r *report) acceptTiming() error {
	if r.Expired != 0 {
		return errors.New("出现令牌到期或换令牌超时关闭")
	}
	if r.Samples <= 0 || r.Refreshes == 0 {
		return errors.New("样本或换令牌观测缺失")
	}
	if r.PeakResident > 1536<<20 {
		return errors.New("push RSS 超出 1536 MiB")
	}
	switch r.Mode {
	case "control", "slow", "baseline", "single", "adapter", "revoke", "overload":
		if r.Missing*1000 > r.Samples {
			return fmt.Errorf("端到端时延样本无效，已匹配 %d，缺少平台时间 %d", r.Samples, r.Missing)
		}
	}
	switch r.Mode {
	case "control", "slow", "baseline", "single", "adapter", "revoke":
		if r.DeliveryMS >= 200 || r.EndToEndMS >= 1500 {
			return fmt.Errorf("G1 超限，写出 %.2f ms，端到端 %.2f ms", r.DeliveryMS, r.EndToEndMS)
		}
	}
	return nil
}

func (r *report) accept(control *report) error {
	if err := r.acceptTiming(); err != nil {
		return err
	}
	switch r.Mode {
	case "slow":
		return r.acceptSlow(control)
	case "rolling":
		if r.MaxReconnectMS > 60000 || r.Restored != r.Pages {
			return errors.New("G5 存在 60 秒内未恢复的连接")
		}
	case "revoke":
		if r.Revoked != 5200 || r.MaxRevokeMS > 5000 {
			return errors.New("G7 吊销或停用没有及时生效")
		}
	case "adapter":
		return r.acceptAdapter()
	case "overload":
		return r.acceptOverload()
	}
	return nil
}

func (r *report) acceptSlow(control *report) error {
	if control == nil || control.Mode != "control" || control.Pages != r.Pages {
		return errors.New("G4 缺少同配置对照运行")
	}
	if r.HeartbeatCloses > 0 || r.SlowNotices != 100 {
		return errors.New("限速读取的 100 个连接中存在无溢出提示或慢读关闭的连接，或出现心跳超时")
	}
	if r.EndToEndMS-control.EndToEndMS >= 50 || r.DeliveryMS-control.DeliveryMS >= 50 {
		return errors.New("G4 时延增量达到 50 ms")
	}
	return nil
}

func (r *report) acceptAdapter() error {
	if r.Property == 0 || r.Status == 0 || r.Command == 0 || r.UpstreamDropped != 0 {
		return errors.New("停用 taosAdapter 时推送中断、丢弃或缺少更新类型")
	}
	return nil
}

func (r *report) acceptOverload() error {
	if r.UpstreamDropped <= 0 {
		return errors.New("单租户负载未达到丢弃条件")
	}
	if r.EndToEndMS >= 1500 {
		return errors.New("单租户超载影响其他租户的正常投递")
	}
	return nil
}

func (r *report) persist(dir string) error {
	if !filepath.IsLocal(r.Mode) || filepath.Base(r.Mode) != r.Mode {
		return errors.New("压测场景名非法")
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, r.Mode+".json"), b, 0o600)
}

func controlReport(dir string) (*report, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	b, err := root.ReadFile("control.json")
	if err := errors.Join(err, root.Close()); err != nil {
		return nil, err
	}
	r := new(report)
	if err := json.Unmarshal(b, r); err != nil {
		return nil, err
	}
	if err := r.accept(nil); err != nil {
		return nil, err
	}
	return r, nil
}

type metricsQuery func(context.Context, string, time.Time) (float64, error)

func (query metricsQuery) measure(ctx context.Context, start, end time.Time, r *report) error {
	window := "[" + strconv.FormatInt(end.Sub(start).Milliseconds(), 10) + "ms]"
	// 每次单独启动临时实例。关闭原因标签首次关闭才会出现，increase 会漏掉首次采样的非零值。
	closes := func(reasons string) string {
		return `sum(max_over_time(iot_push_closes_total{reason=~"` + reasons + `"}` + window + `)) or vector(0)`
	}
	delivery := `iot_push_delivery_duration_seconds_bucket{type="property"}` + window
	queries := []struct {
		dst  *float64
		expr string
	}{
		{&r.DeliveryMS, `1000 * histogram_quantile(0.99, sum by (le) (increase(` + delivery + `)))`},
		{&r.PeakResident, `max(max_over_time(process_resident_memory_bytes{service="push"}` + window + `))`},
		{&r.SlowCloses, closes("slow_consumer")},
		{&r.HeartbeatCloses, closes("heartbeat")},
		{&r.Expired, closes("token_expired|reauthentication_timeout")},
		{&r.UpstreamDropped, `sum(increase(iot_push_dropped_total{reason="upstream"}` + window + `))`},
	}
	for _, metric := range queries {
		v, err := query(ctx, metric.expr, end)
		if err != nil {
			return err
		}
		*metric.dst = v
	}
	return nil
}
