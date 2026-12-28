package stage

import (
	"crypto/sha256"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

func TestRollupPrivateBatch(t *testing.T) {
	ctx := t.Context()
	b := rollup.Batch{
		TenantID: idgen.New(), ID: idgen.New(), ProductID: idgen.New(), GenerationID: idgen.New(), WindowID: idgen.New(),
		Start: time.Unix(0, 0).UTC(), Granularity: "day", Page: 1, Devices: []uuid.UUID{idgen.New()}, Paths: []string{"a", "b", "c"},
	}
	bucket := memoryBucket{}
	store := Rollups{Bucket: bucket}
	metrics := make([]analytics.Metric, 3)
	require.NoError(t, metrics[0].Add(0, int64(9007199254740993)))
	require.NoError(t, metrics[1].Add(1, 42.5))
	saved, err := store.Put(ctx, b, metrics)
	require.NoError(t, err)
	require.Positive(t, saved.Size)
	path := b.TenantID.String() + "/data/rollup/" + b.GenerationID.String() + "/" + b.ID.String()
	require.Contains(t, bucket, path)
	actual, err := store.Get(ctx, saved)
	require.NoError(t, err)
	require.Equal(t, metrics[0].First, actual[0].First)
	require.Equal(t, metrics[0].Total(), actual[0].Total())
	require.Equal(t, metrics[1], actual[1])
	require.Equal(t, analytics.Metric{}, actual[2])
	for _, modify := range []func(*rollup.Batch){
		func(b *rollup.Batch) { b.Digest[0] ^= 1 },
		func(b *rollup.Batch) { b.Size++ },
		func(b *rollup.Batch) { b.Page++ },
		func(b *rollup.Batch) { b.Granularity = "hour" },
		func(b *rollup.Batch) { b.ProductID = idgen.New() },
		func(b *rollup.Batch) { b.TenantID = idgen.New() },
		func(b *rollup.Batch) { b.Paths = []string{"q"} },
	} {
		changed := saved
		modify(&changed)
		_, err := store.Get(ctx, changed)
		require.ErrorIs(t, err, rollup.ErrIntegrity)
	}
	var wire datav1.RollupBatch
	require.NoError(t, proto.Unmarshal(bucket[path], &wire))
	wire.Metrics[0].IntegerSum = "4"
	body, err := proto.Marshal(&wire)
	require.NoError(t, err)
	bucket[path] = body
	saved.Digest, saved.Size = sha256.Sum256(body), int64(len(body))
	_, err = store.Get(ctx, saved)
	require.ErrorIs(t, err, rollup.ErrIntegrity)
	require.NoError(t, store.Delete(ctx, saved))
	require.Empty(t, bucket)
	_, err = store.Get(ctx, saved)
	require.ErrorIs(t, err, rollup.ErrIntegrity)
	_, err = store.Put(ctx, b, metrics[:1])
	require.ErrorIs(t, err, rollup.ErrIntegrity)
	_, err = Rollups{}.Put(ctx, b, metrics)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	_, err = Rollups{}.Get(ctx, saved)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.ErrorIs(t, Rollups{}.Delete(ctx, b), biz.ErrUnavailable)
	require.ErrorIs(t, store.Delete(ctx, rollup.Batch{}), rollup.ErrIntegrity)
}
