package stage

import (
	"context"
	"crypto/sha256"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/ruleagg"
)

type memoryBucket map[string][]byte

func (b memoryBucket) Put(_ context.Context, k oss.Key, v []byte, _ string) error {
	b[k.String()] = v
	return nil
}

func (b memoryBucket) Get(_ context.Context, k oss.Key, _ int64) ([]byte, error) {
	data, ok := b[k.String()]
	if !ok {
		return nil, oss.ErrNotFound
	}
	return data, nil
}

func (b memoryBucket) Delete(_ context.Context, k oss.Key) error { delete(b, k.String()); return nil }

func TestAggregateStage(t *testing.T) {
	bucket := memoryBucket{}
	store := Aggregates{Bucket: bucket}
	ref := ruleagg.Ref{TenantID: idgen.New(), ReadID: idgen.New(), AttemptID: idgen.New()}
	dig := sha256.Sum256([]byte("checkpoint"))
	ctx := t.Context()
	state := ruleagg.State{Metrics: make([]analytics.Metric, 100), PendingTS: new(int64(7)), Winners: make(map[int]ruleagg.Head)}
	for i := range state.Metrics {
		var value any = int64(math.MaxInt64)
		if i%2 == 0 {
			value = math.MaxFloat64 / 10
		}
		for j := range 3 {
			require.NoError(t, state.Metrics[i].Add(int64(j), value))
		}
		state.Winners[i] = ruleagg.Head{ReceiveTS: 9, MID: idgen.New(), Value: value}
	}
	saved, err := store.Put(ctx, ref, dig, state)
	require.NoError(t, err)
	require.Len(t, bucket, 1)
	for k, v := range bucket {
		require.True(t, strings.HasPrefix(k, ref.TenantID.String()+"/data/aggregate-stage/"))
		require.Less(t, len(v), maxAggregateBytes)
	}
	actual, err := store.Get(ctx, saved, dig)
	require.NoError(t, err)
	require.Equal(t, state, actual)
	_, err = store.Get(ctx, saved, [32]byte{})
	require.ErrorIs(t, err, biz.ErrUnavailable)
	_, err = store.Get(ctx, ref, dig)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.NoError(t, store.Delete(ctx, saved))
	_, err = store.Get(ctx, saved, dig)
	require.ErrorIs(t, err, ruleagg.ErrMissing)
	require.Error(t, store.Delete(ctx, ruleagg.Ref{}))
}
