package tdengine

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/data/internal/biz/cmdlog"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

func TestSharedWriterQueries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := new(Reads)
		var release [4]func(<-chan struct{})
		var pending [4]chan struct{}
		for i := range release {
			fn, err := r.acquire(t.Context())
			require.NoError(t, err)
			release[i] = fn
			pending[i] = make(chan struct{})
		}
		// 四条正常的 SQL 尚未超时。下一条等待，某条释放即可继续。
		got := make(chan error, 1)
		go func() {
			fn, err := r.acquire(t.Context())
			if err == nil {
				fn(pending[0])
			}
			got <- err
		}()
		synctest.Wait()
		require.Empty(t, got)
		release[0](nil)
		require.NoError(t, <-got)
		for i := 1; i < len(release); i++ {
			release[i](pending[i])
		}
		// 四条查询都已超时而驱动尚未退出，所有入口都拒绝启动新的驱动操作。
		require.ErrorIs(t, r.Probe(t.Context()), ingest.ErrUnavailable)
		_, err := r.Revisions(t.Context(), cmdlog.Query{})
		require.ErrorIs(t, err, ingest.ErrUnavailable)
		_, err = r.Load(t.Context(), ingest.Device{}, route.Database{}, nil, time.Now())
		require.ErrorIs(t, err, ingest.ErrUnavailable)
		close(pending[2])
		fn, err := r.acquire(t.Context())
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err = r.acquire(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		fn(nil)
		for i, ch := range pending {
			if i != 2 {
				close(ch)
			}
		}
		for range release {
			done, err := r.acquire(t.Context())
			require.NoError(t, err)
			t.Cleanup(func() { done(nil) })
		}
	})
}
