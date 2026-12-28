//go:build integration

package workflow

import (
	"crypto/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/pkg/testutil"
)

func TestWorkflowLatest(t *testing.T) {
	ctx := t.Context()
	server, err := testutil.StartValkey(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, server.Terminate()) })
	admin := server.NewClient(t)
	open := func(name string, acl ...string) *cache.Client {
		t.Helper()
		pwd := rand.Text()
		args := make([]any, 0, 8+len(acl))
		args = append(args, "ACL", "SETUSER", name, "on", ">"+pwd, "+@connection", "+time", "+hmget")
		for _, part := range acl {
			args = append(args, part)
		}
		require.NoError(t, admin.Do(ctx, args...).Err())
		cfg := cache.DefaultConfig(name)
		cfg.Addrs = []string{server.Addr}
		cfg.Username, cfg.Password, cfg.MaxRetries = name, pwd, -1
		client, err := cache.Open(cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, client.Close()) })
		return client
	}
	epoch := idgen.New()
	writer, err := latest.NewProofWriter(open("data-writer", "~iot:dp:*", "~iot:dp-proof:*",
		"+hvals", "+hset", "+hdel", "+del", "+expire", "+evalsha", "+eval"), epoch)
	require.NoError(t, err)
	reader, err := latest.NewRuleReader(open("rule-eval", "%R~iot:dp:*", "%R~iot:dp-proof:*",
		"+hstrlen", "+evalsha_ro", "+eval_ro"), epoch)
	require.NoError(t, err)
	p := Projection{Reader: reader}
	update := latest.Update{
		TenantID: idgen.New(), DeviceID: idgen.New(), ProductID: idgen.New(), MID: idgen.New(),
		ModelVersion: 4, ReceiveTime: clock.Real().Now().Add(30 * time.Second).Truncate(time.Millisecond),
	}
	fill := writer.Apply(ctx, []latest.Update{update})[0]
	require.NoError(t, fill.Err)

	require.NoError(t, writer.MarkProofBackfilled(ctx, update.TenantID, update.DeviceID, nil,
		latest.BackfillEvidence{FillID: fill.FillID, HistoryComplete: true, CheckpointReady: true}))
	update.Points = []*eventv1.PropertyPoint{
		{
			PropertyId: "sensor", RuleEligible: new(true), SampleTime: timestamppb.New(update.ReceiveTime),
			Value: &eventv1.PropertyValue{Value: &eventv1.PropertyValue_JsonValue{JsonValue: `[{"x":42,"y":7}]`}},
		},
	}
	require.NoError(t, writer.Apply(ctx, []latest.Update{update})[0].Err)
	device := update.DeviceID.String()
	fields := map[string][]string{device: {"sensor[0].x", "sensor[0].y", "missing"}}
	got, err := p.Read(ctx, update.TenantID.String(), fields)
	require.NoError(t, err)
	x := got[device]["sensor[0].x"]
	require.Equal(t, int64(42), x.Reading.Value.Int)
	require.True(t, x.Reading.Proven)
	require.Equal(t, update.ProductID.String(), x.ProductID)
	require.Equal(t, "absent", got[device]["missing"].Reading.Reason)
	cross, err := p.Read(ctx, uid(), fields)
	require.NoError(t, err)
	require.False(t, cross[device]["sensor[0].x"].Reading.Proven)
	_, err = p.Read(ctx, uid(), map[string][]string{"bad": {"p"}})
	require.Error(t, err)
}
