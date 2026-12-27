//go:build integration

package valkey

import (
	"crypto/rand"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

func TestQuerySnapshots(t *testing.T) {
	ctx := t.Context()
	v, err := testutil.StartValkey(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, v.Terminate()) })
	admin := v.NewClient(t)
	w := latest.NewWriter(&cache.Client{UniversalClient: admin})
	tenant, one, two := idgen.New(), idgen.New(), idgen.New()
	at := time.Now().Truncate(time.Millisecond)
	pts := []*eventv1.PropertyPoint{
		{PropertyId: "Temp", SampleTime: timestamppb.New(at), Value: &eventv1.PropertyValue{Value: &eventv1.PropertyValue_DoubleValue{DoubleValue: 1.25}}},
		{PropertyId: "M:obj", SampleTime: timestamppb.New(at), Value: &eventv1.PropertyValue{Value: &eventv1.PropertyValue_JsonValue{JsonValue: `{"name":"中文"}`}}},
	}
	require.NoError(t, w.MarkBackfilled(ctx, tenant, one, pts))
	require.NoError(t, w.Apply(ctx, []latest.Update{{TenantID: tenant, DeviceID: two, Points: pts}})[0].Err)
	cfg := cache.DefaultConfig("data-api")
	cfg.Addrs, cfg.Username, cfg.Password = []string{v.Addr}, "data_query", rand.Text()
	require.NoError(t, admin.Do(ctx, "ACL", "SETUSER", cfg.Username, "on", ">"+cfg.Password,
		"~iot:dp:*", "+@connection", "+hgetall", "+hmget").Err())
	c, err := cache.Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	s := Snapshots{Reader: latest.NewReader(c)}
	ids := []uuid.UUID{one, two}
	key := latest.Key(tenant, one)
	before := admin.HGetAll(ctx, key).Val()
	got, err := s.Get(ctx, tenant, ids[:1], []string{"Temp"})
	require.NoError(t, err)
	require.True(t, got[one].Complete)
	require.Equal(t, query.Samples{"Temp": {TS: at.UnixMilli(), Value: 1.25}}, got[one].Values)
	got, err = s.Get(ctx, tenant, ids, nil)
	require.NoError(t, err)
	require.True(t, got[one].Complete)
	require.False(t, got[two].Complete)
	require.Equal(t, query.JSON(`{"name":"中文"}`), got[two].Values["M:obj"].Value)
	require.Equal(t, before, admin.HGetAll(ctx, key).Val())
	got, err = s.Get(ctx, idgen.New(), ids, nil)
	require.NoError(t, err)
	require.Empty(t, got[one].Values)
	require.NoError(t, admin.HSet(ctx, key, "Temp", "broken").Err())
	for _, set := range [][]uuid.UUID{ids[:1], ids} {
		_, err = s.Get(ctx, tenant, set, nil)
		require.Error(t, err)
	}
}
