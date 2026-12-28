package server

import (
	"context"
	"crypto/rand"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

func rollupWiring(t *testing.T) (*wiring, *clock.Fake) {
	t.Helper()
	cfg := conf.DefaultConfig()
	cfg.App.Env = app.EnvTest
	cfg.App.Admin.Addr = ""
	cfg.App.Shutdown.DrainDelay = 0
	clk := clock.NewFake(time.Unix(1, 0))
	a, err := app.New(t.Context(), cfg.App, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard),
		app.WithClock(clk))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, a.Close(context.Background())) })
	return &wiring{app: a, cfg: &cfg}, clk
}

type rollupClaims struct {
	rollup.Writes
	calls  atomic.Int64
	tenant uuid.UUID
}

func (r *rollupClaims) ClaimBatch(_ context.Context, tenant uuid.UUID) (rollup.Batch, error) {
	if r.tenant != tenant {
		return rollup.Batch{}, biz.ErrPermissionDenied
	}
	r.calls.Add(1)
	return rollup.Batch{}, biz.ErrUnavailable
}

func TestRollupRotation(t *testing.T) {
	t.Parallel()
	w, clk := rollupWiring(t)
	claims := &rollupClaims{tenant: idgen.New()}
	gate, err := (rollout.Config{Internal: claims.tenant.String()}).Compile("prod")
	require.NoError(t, err)
	w.rollout = gate
	writer := rollup.Writer{Internal: w.rollout.Internal, Store: claims}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var visited, denied atomic.Int64
	round := 0
	list := func(context.Context) ([]uuid.UUID, error) {
		round++
		if round == 1 {
			clk.Advance(time.Second)
			return nil, biz.ErrUnavailable
		}
		return []uuid.UUID{claims.tenant, idgen.New()}, nil
	}
	work := func(ctx context.Context, id uuid.UUID) error {
		_, err := writer.Run(ctx, id)
		if err == nil && id != claims.tenant {
			denied.Add(1)
		}
		if visited.Add(1) == 2 {
			cancel()
		}
		return err
	}
	task := w.rotation("rollup-writer", time.Second, 2, nil, list, work)
	require.NoError(t, task.Run(ctx))
	require.Equal(t, 2, round)
	require.EqualValues(t, 1, claims.calls.Load())
	require.EqualValues(t, 1, denied.Load())
	require.Zero(t, clk.Waiters())
	_, err = w.rotate(ctx, task.Name(), 2, []uuid.UUID{claims.tenant}, work)
	require.ErrorIs(t, err, context.Canceled)
	require.EqualValues(t, 1, claims.calls.Load())
}

func TestRollupWriterRegistration(t *testing.T) {
	t.Parallel()
	w, _ := rollupWiring(t)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, w.addRollupWriter(canceled), context.Canceled)
	w.cfg.OSS = oss.DefaultConfig()
	require.NoError(t, w.addRollupWriter(t.Context()))
	require.Nil(t, w.bucket)
	w.cfg.OSS.Endpoint = "invalid"
	require.Error(t, w.addRollupWriter(t.Context()))
	w.cfg.OSS.Endpoint = "http://127.0.0.1:8333"
	w.cfg.OSS.AccessKey, w.cfg.OSS.SecretKey = rand.Text(), rand.Text()+rand.Text()
	w.write = &writerUnit{}
	require.NoError(t, w.addRollupWriter(t.Context()))
	bucket := w.bucket
	require.NotNil(t, bucket)
	require.NoError(t, w.openObjects())
	require.Same(t, bucket, w.bucket)
}
