package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/script/internal/biz"
)

type productFunc func(context.Context, biz.Key) (*productv1.ProductScript, error)

func (f productFunc) ResolveProductScript(ctx context.Context, tenantID, productID uuid.UUID, version int64) (*productv1.ProductScript, error) {
	return f(ctx, biz.Key{TenantID: tenantID, ProductID: productID, Version: version})
}

func source(version int64, code string) *productv1.ProductScript {
	hash := sha256.Sum256([]byte(code))
	return &productv1.ProductScript{Version: version, Source: code, SourceSha256: hex.EncodeToString(hash[:])}
}

func TestCacheAndIsolation(t *testing.T) {
	metrics, err := NewMetrics(prometheus.NewRegistry(), clock.Real(), slog.New(slog.DiscardHandler), "p0", 4)
	require.NoError(t, err)
	var calls atomic.Int32
	src := NewSources(clock.Real(), productFunc(func(_ context.Context, k biz.Key) (*productv1.ProductScript, error) {
		calls.Add(1)
		return source(k.Version, k.TenantID.String()+k.ProductID.String()), nil
	}), metrics, 2, 512)
	a := biz.Key{TenantID: uuid.UUID{1}, ProductID: uuid.UUID{2}, Version: 9}
	b, c, d := a, a, a
	b.TenantID[0]++
	c.ProductID[0]++
	d.Version++
	for _, k := range []biz.Key{a, b, a, c, b, d} {
		got, err := src.Load(t.Context(), k, biz.Decode)
		require.NoError(t, err)
		require.Equal(t, k.TenantID.String()+k.ProductID.String(), got.Code)
	}
	require.Equal(t, int32(5), calls.Load())
}

func TestNegativeCache(t *testing.T) {
	for _, tc := range []struct {
		name          string
		reply         *productv1.ProductScript
		err, expected error
		cache         bool
	}{
		{"product missing", nil, errorx.NotFound("PRODUCT_NOT_FOUND", ""), biz.ErrScriptNotFound, true},
		{"version missing", nil, errorx.NotFound("PRODUCT_SCRIPT_NOT_FOUND", ""), biz.ErrScriptNotFound, true},
		{"nil", nil, nil, biz.ErrSourceMismatch, true},
		{"version", source(11, "tenant script"), nil, biz.ErrSourceMismatch, true},
		{"digest", &productv1.ProductScript{Version: 10, Source: "tenant script"}, nil, biz.ErrSourceMismatch, true},
		{"limit", source(10, strings.Repeat("x", biz.MaxSource+1)), nil, biz.ErrCompileFailed, true},
		{"empty", source(10, ""), nil, biz.ErrCompileFailed, true},
		{"outage", nil, context.DeadlineExceeded, biz.ErrUnavailable, false},
		{"access", nil, errorx.PermissionDenied(errorx.ReasonPermissionDenied, ""), biz.ErrUnavailable, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1000, 0))
			var logs bytes.Buffer
			metrics, err := NewMetrics(prometheus.NewRegistry(), clk, slog.New(slog.NewJSONHandler(&logs, nil)), "p0", 4)
			require.NoError(t, err)
			var calls atomic.Int32
			src := NewSources(clk, productFunc(func(context.Context, biz.Key) (*productv1.ProductScript, error) {
				calls.Add(1)
				return tc.reply, tc.err
			}), metrics, 10, 1<<20)
			for range 2 {
				_, err := src.Load(ctx, biz.Key{Version: 10}, biz.Encode)
				require.ErrorIs(t, err, tc.expected)
				e, ok := errors.AsType[*errorx.Error](err)
				require.True(t, ok)
				if errors.Is(tc.expected, biz.ErrUnavailable) {
					require.Equal(t, "2000", e.Metadata()["retry_after_ms"])
				}
				if errors.Is(tc.expected, biz.ErrSourceMismatch) {
					require.Equal(t, "source_mismatch", e.Metadata()["cause"])
					require.Contains(t, logs.String(), biz.Encode.String())
					require.NotContains(t, logs.String(), "tenant script")
				}
			}
			if tc.cache {
				require.Equal(t, int32(1), calls.Load())
				clk.Advance(10 * time.Second)
				_, err = src.Load(ctx, biz.Key{Version: 10}, biz.Decode)
				require.ErrorIs(t, err, tc.expected)
			}
			require.Equal(t, int32(2), calls.Load())
		})
	}
}

func TestSourceSingleflight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, err := NewMetrics(prometheus.NewRegistry(), clock.Real(), slog.New(slog.DiscardHandler), "p0", 4)
		require.NoError(t, err)
		gate := make(chan struct{})
		var calls atomic.Int32
		src := NewSources(clock.Real(), productFunc(func(ctx context.Context, k biz.Key) (*productv1.ProductScript, error) {
			calls.Add(1)
			<-gate
			return source(k.Version, "hello"), ctx.Err()
		}), m, 20, 1024)
		k := biz.Key{Version: 1}
		ctx, cancel := context.WithCancel(t.Context())
		canceled := make(chan error, 1)
		go func() {
			_, err := src.Load(ctx, k, biz.Decode)
			canceled <- err
		}()
		synctest.Wait()
		require.Equal(t, int32(1), calls.Load())
		cancel()
		require.ErrorIs(t, <-canceled, context.Canceled)
		const n = 16
		waiters := make(chan error, n)
		for range n {
			go func() {
				_, err := src.Load(t.Context(), k, biz.Transform)
				waiters <- err
			}()
		}
		synctest.Wait()
		close(gate)
		for range n {
			require.NoError(t, <-waiters)
		}
		got, err := src.Load(t.Context(), k, biz.Encode)
		require.NoError(t, err)
		require.Equal(t, "hello", got.Code)
		require.Equal(t, int32(1), calls.Load())
	})
}
