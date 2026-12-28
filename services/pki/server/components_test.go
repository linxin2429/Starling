package server

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/pki/internal/data"
)

func TestSignerLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		clk := clock.NewFake(time.Unix(0, 0))
		a, err := app.New(t.Context(), app.DefaultConfig("pki"), app.WithoutDefaultLogger(), app.WithClock(clk), app.WithLogWriter(&logs))
		require.NoError(t, err)
		defer func() { require.NoError(t, a.Close(context.WithoutCancel(t.Context()))) }()
		m, err := data.NewMetrics(a.Metrics())
		require.NoError(t, err)
		gauge := func() float64 {
			mfs, err := a.Metrics().Gather()
			require.NoError(t, err)
			for _, mf := range mfs {
				if mf.GetName() == "iot_pki_signer_ready" {
					require.Len(t, mf.GetMetric(), 1)
					require.Empty(t, mf.GetMetric()[0].GetLabel())
					return mf.GetMetric()[0].GetGauge().GetValue()
				}
			}
			t.Fatal("缺少签发材料检查指标")
			return -1
		}
		require.Zero(t, gauge())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		count := 0
		var deadlines []time.Duration
		var probeErr error
		probe := func(probeCtx context.Context) error {
			count++
			deadline, _ := probeCtx.Deadline()
			deadlines = append(deadlines, time.Until(deadline))
			return probeErr
		}
		done := make(chan error, 1)
		go func() { done <- signerLoop(ctx, a, probe, m) }()
		synctest.Wait()
		failure := errors.New("内部错误含敏感的模拟材料")
		for _, tc := range []struct {
			step  time.Duration
			err   error
			count int
			value float64
		}{
			{0, nil, 1, 1},
			{29 * time.Second, failure, 1, 1},
			{time.Second, failure, 2, 0},
			{30 * time.Second, failure, 3, 0},
			{30 * time.Second, nil, 4, 1},
			{30 * time.Second, nil, 5, 1},
		} {
			probeErr = tc.err
			clk.Advance(tc.step)
			synctest.Wait()
			require.Equal(t, tc.count, count)
			require.Equal(t, tc.value, gauge())
		}
		cancel()
		require.NoError(t, <-done)
		require.Zero(t, clk.Waiters())
		for _, deadline := range deadlines {
			require.Equal(t, 5*time.Second, deadline)
		}
		// 停机发生在解封期间时，检查随服务取消。保留最近一次采样，避免把正常退出误报为 KMS 故障。
		closing, stop := context.WithCancel(t.Context())
		defer stop()
		require.NoError(t, signerLoop(closing, a, func(probe context.Context) error {
			stop()
			return probe.Err()
		}, m))
		require.Equal(t, 1.0, gauge())
		require.Zero(t, clk.Waiters())
		require.Equal(t, 1, strings.Count(logs.String(), "PKI 签发材料不可用"))
		require.Equal(t, 2, strings.Count(logs.String(), "PKI 签发材料可用"))
		require.Contains(t, logs.String(), "ERROR")
		require.NotContains(t, logs.String(), failure.Error())
	})
}

func TestSecurityLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewFake(time.Date(2026, 7, 11, 23, 50, 0, 0, time.UTC))
		a, err := app.New(t.Context(), app.DefaultConfig("pki"), app.WithoutDefaultLogger(), app.WithClock(clk))
		require.NoError(t, err)
		defer func() { require.NoError(t, a.Close(context.WithoutCancel(t.Context()))) }()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		n := 0
		collect := func(context.Context) error {
			n++
			if n == 1 {
				return errors.New("采样失败")
			}
			return nil
		}
		done := make(chan error, 1)
		go func() { done <- securityLoop(ctx, a, collect) }()
		synctest.Wait()
		require.Equal(t, 1, n)
		for i, d := range []time.Duration{5 * time.Minute, 5 * time.Minute, 24 * time.Hour} {
			clk.Advance(d)
			synctest.Wait()
			require.Equal(t, i+2, n)
		}
		cancel()
		require.NoError(t, <-done)
		require.Zero(t, clk.Waiters())
	})
}
