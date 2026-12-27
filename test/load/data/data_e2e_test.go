//go:build e2e

package data

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/test/load/pipeline"
)

const scenario = "p2-baseline"

func pools(s *pipeline.Session) (map[string]*samplePool, error) {
	file := filepath.Clean(s.CredentialsPath)
	info, err := os.Lstat(file)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		return nil, errors.New("设备凭据必须是仅当前用户可读的普通文件")
	}
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	p, err := selectDevices(f, s.Products, 2048)
	return p, errors.Join(err, f.Close())
}

func runPublication(ctx context.Context, s *pipeline.Session, gw, adapter endpoint) (map[string]summary, error) {
	clk := clock.Real()
	if err := waitUntil(ctx, clk, s.SteadyStart.Add(30*time.Second)); err != nil {
		return nil, err
	}
	var seen [2]measurements
	g, ctx := errgroup.WithContext(ctx)
	for i, alias := range []string{"load_a", "load_b"} {
		g.Go(func() error {
			p := publisher{
				clk: clk, gateway: gw, adapter: adapter, database: s.Databases[alias],
				password: os.Getenv("IOT_TDENGINE_READER_PASSWORD"),
				login:    func(ctx context.Context) (string, error) { return pipeline.AdminToken(ctx, scenario, alias) },
			}
			var err error
			seen[i], err = p.evolve(ctx, 50)
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	for k, v := range seen[1] {
		seen[0][k] = append(seen[0][k], v...)
	}
	return seen[0].summarize(), nil
}

func runQueries(ctx context.Context, s *pipeline.Session, gw endpoint, r *record) error {
	devices, err := pools(s)
	if err != nil {
		return err
	}
	clk := clock.Real()
	actor := func(alias string) (reader, error) {
		if devices[alias] == nil {
			return reader{}, fmt.Errorf("缺少 %s 的设备记录", alias)
		}
		token, err := pipeline.AdminToken(ctx, scenario, alias)
		return reader{clk: clk, gateway: gw, token: token, pool: devices[alias], start: s.SteadyStart}, err
	}
	if err := waitUntil(ctx, clk, s.SteadyStart.Add(3*time.Minute)); err != nil {
		return err
	}
	normal, err := actor("load_b")
	if err != nil {
		return err
	}
	base, _, err := queryPhase(ctx, normal, reader{}, clk.Now(), 4, 0)
	if err != nil {
		return err
	}
	r.Baseline = base.summarize()
	second, err := actor("load_b")
	if err != nil {
		return err
	}
	pressure, err := actor("load_a")
	if err != nil {
		return err
	}
	start := clk.Now()
	loaded, counts, err := queryPhase(ctx, second, pressure, start, 4, 16)
	if err != nil {
		return err
	}
	r.Isolated, r.Pressure = loaded.summarize(), counts
	return verifyPressure(ctx, start, r.Pressure)
}

// verifyPressure 对照 data-api 自己的拒绝与超时，避免只在网关发生限流就判定租户名额已占满。
func verifyPressure(ctx context.Context, start time.Time, pressure []saturation) error {
	for i := range pressure {
		until := start.Add(time.Duration(i+1) * time.Minute)
		for status, dst := range map[string]*float64{
			"timeout":  &pressure[i].ServerTimeouts,
			"rejected": &pressure[i].ServerRejections,
		} {
			expr := `sum(increase(iot_data_queries_total{query="aggregate",result="` + status + `"}[1m])) or vector(0)`
			n, err := pipeline.QueryMetric(ctx, expr, until)
			if err != nil {
				return err
			}
			*dst = n
		}
	}
	return nil
}

func runData(ctx context.Context, s *pipeline.Session) (record, error) {
	r := record{RunID: s.RunID}
	gw, err := local("IOT_APIGW_HTTP_PORT", 18082)
	if err != nil {
		return r, err
	}
	defer gw.client.CloseIdleConnections()
	adapter, err := local("IOT_TDENGINE_READER_PORT", 6051)
	if err != nil {
		return r, err
	}
	defer adapter.client.CloseIdleConnections()
	steady, cancel := context.WithDeadline(ctx, s.SteadyEnd)
	defer cancel()
	g, steady := errgroup.WithContext(steady)
	g.Go(func() error {
		var publishErr error
		r.Schema, publishErr = runPublication(steady, s, gw, adapter)
		return publishErr
	})
	g.Go(func() error { return runQueries(steady, s, gw, &r) })
	err = g.Wait()
	return r, err
}

// TestDataLoad 在同一次双租户、十万设备与每秒一万条消息负载下测量 G5、G6、G7。
func TestDataLoad(t *testing.T) {
	if os.Getenv("IOT_TEST_SUITE") != "load" {
		t.Skip("仅供独立压测项目执行")
	}
	ctx, cancel := signal.NotifyContext(t.Context(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	s, err := pipeline.StartSession(ctx, scenario, 0)
	require.NoError(t, err)
	defer func() {
		if err := s.Close(); err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("关闭模拟器: %v", err)
		}
	}()
	r, runErr := runData(ctx, s)
	report, err := json.Marshal(r, json.Deterministic(true))
	require.NoError(t, err)
	t.Logf("data 专项测量 %s", report)
	require.NoError(t, os.WriteFile(filepath.Join(s.RunDir, "data.json"), report, 0o600))
	require.NoError(t, runErr)
	require.NoError(t, s.Wait())
	require.NoError(t, s.ValidateBaseline(ctx))
	require.NoError(t, r.check())
}
