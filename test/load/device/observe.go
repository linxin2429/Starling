package device

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/linxin2429/Starling/pkg/clock"
)

// Config 为重连压测的设备专项观测参数。凭据只在内存中使用，输出文件不包含请求内容、令牌或连接串。
type Config struct {
	PGURL, PrometheusURL, BaseURL string
	Token, TenantID, ProductID    string
	OutDir                        string
	// Start 为首台设备主动断开的计划时间。
	Start time.Time
}

const (
	// 10 万台设备分散在 60 秒内断开，每台在断开 8 秒后重连。
	stormWindow = 68 * time.Second
	callTimeout = 5 * time.Second
)

type report struct {
	StartMS  int64          `json:"start_ms"`
	EndMS    int64          `json:"end_ms"`
	Postgres postgresReport `json:"postgres"`
	Device   deviceMetrics  `json:"device"`
	Probes   []probe        `json:"probes"`
	Passed   bool           `json:"passed"`
}

func (cfg Config) validate() error {
	if cfg.Start.IsZero() || cfg.Token == "" || cfg.PGURL == "" || cfg.OutDir == "" {
		return errors.New("缺少设备专项的开始时间、身份、数据库地址或输出目录")
	}
	for _, v := range []string{cfg.TenantID, cfg.ProductID} {
		id, err := uuid.Parse(v)
		if err != nil || id == uuid.Nil || id.String() != v {
			return errors.New("设备专项的租户和产品 ID 必须是标准 UUID")
		}
	}
	for _, v := range []string{cfg.BaseURL, cfg.PrometheusURL} {
		if !validBaseURL(v) {
			return errors.New("设备专项的服务地址必须为不含凭据与查询参数的 HTTP(S) 地址")
		}
	}
	return nil
}

func validBaseURL(v string) bool {
	u, err := url.Parse(v)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" && u.User == nil &&
		u.RawQuery == "" && u.Fragment == ""
}

// Observe 评估 device 的连接池等待与北向操作，同时记录处理耗时 P99、数据库提交耗时、WAL、关系大小与连接数。
// SIM-6 主流程另行核实注入速率、积压、DLQ 和在线集合。须在首次断开之前调用。
func Observe(ctx context.Context, cfg Config) (err error) {
	if err := cfg.validate(); err != nil {
		return err
	}
	clk := clock.Real()
	if !clk.Now().Before(cfg.Start) {
		return errors.New("设备专项观测启动过晚，已错过重连注入窗口")
	}
	if err := waitUntil(ctx, clk, cfg.Start.Add(-callTimeout)); err != nil {
		return err
	}
	dialCtx, cancel := context.WithTimeout(ctx, callTimeout)
	conn, err := pgx.Connect(dialCtx, cfg.PGURL)
	cancel()
	if err != nil {
		// 不回显 pgx 的连接参数。
		return errors.New("连接 iot_device 监控账号失败")
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), callTimeout)
		defer cancel()
		err = errors.Join(err, conn.Close(closeCtx))
	}()
	c := &http.Client{Timeout: callTimeout, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	return observe(ctx, cfg, clk, c, func(ctx context.Context) (pgSnapshot, error) { return snapshot(ctx, conn) })
}

func observe(ctx context.Context, cfg Config, clk clock.Clock, client *http.Client,
	read func(context.Context) (pgSnapshot, error),
) error {
	end := cfg.Start.Add(stormWindow)
	r := report{StartMS: cfg.Start.UnixMilli(), EndMS: end.UnixMilli()}
	var errs []error
	for _, point := range []int{0, 12, 32, 50, int(stormWindow / time.Second)} {
		if err := waitUntil(ctx, clk, cfg.Start.Add(time.Duration(point)*time.Second)); err != nil {
			errs = append(errs, err)
			break
		}
		if point == 0 || point == int(stormWindow/time.Second) {
			sampleCtx, cancel := context.WithTimeout(ctx, callTimeout)
			s, err := read(sampleCtx)
			cancel()
			switch {
			case err != nil:
				errs = append(errs, err)
			case point == 0:
				r.Postgres.Before = s
			default:
				r.Postgres.After = s
			}
			continue
		}
		opCtx, cancel := context.WithDeadline(ctx, end)
		p, err := probeNorthbound(opCtx, cfg, client, clk)
		cancel()
		r.Probes = append(r.Probes, p)
		if err != nil {
			errs = append(errs, fmt.Errorf("重连第 %d 秒北向探测: %w", point, err))
		}
	}
	if ctx.Err() == nil {
		if err := r.Postgres.calculate(); err != nil {
			errs = append(errs, err)
		}
		if err := r.Device.measure(ctx, client, strings.TrimRight(cfg.PrometheusURL, "/"), end); err != nil {
			errs = append(errs, err)
		}
	}
	err := errors.Join(errors.Join(errs...), ctx.Err())
	r.Passed = err == nil
	return errors.Join(err, r.write(cfg.OutDir))
}

func waitUntil(ctx context.Context, clk clock.Clock, at time.Time) error {
	if delay := clk.Until(at); delay > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-clk.After(delay):
		}
	}
	return ctx.Err()
}

func (r *report) write(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("创建设备观测目录: %w", err)
	}
	b, err := json.Marshal(r)
	if err != nil {
		return fmt.Errorf("编码设备观测结果: %w", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "device.json"), b, 0o600); err != nil {
		return fmt.Errorf("写入设备观测结果: %w", err)
	}
	return nil
}
