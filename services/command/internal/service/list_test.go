package service

import (
	"context"
	"crypto/rand"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

type history struct {
	biz.Store
	commands   []biz.Command
	broadcasts []biz.Broadcast
	queries    []biz.Query
}

func (h *history) List(_ context.Context, q biz.Query) ([]biz.Command, error) {
	h.queries = append(h.queries, q)
	start := 0
	if q.BeforeID != uuid.Nil {
		start = 1 + slices.IndexFunc(h.commands, func(c biz.Command) bool { return c.ID == q.BeforeID })
	}
	return h.commands[start:min(start+q.Limit, len(h.commands))], nil
}

func (h *history) ListBroadcasts(_ context.Context, q biz.Query) ([]biz.Broadcast, error) {
	h.queries = append(h.queries, q)
	start := 0
	if q.BeforeID != uuid.Nil {
		start = 1 + slices.IndexFunc(h.broadcasts, func(b biz.Broadcast) bool { return b.ID == q.BeforeID })
	}
	return h.broadcasts[start:min(start+q.Limit, len(h.broadcasts))], nil
}

func setup(t *testing.T) (context.Context, *Service, *history, *clock.Fake) {
	t.Helper()
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)
	codec, err := pagination.NewCodec(key)
	require.NoError(t, err)
	clk := clock.NewFake(time.Date(2026, 12, 1, 12, 15, 23, 0, time.UTC))
	p := &principal.Principal{ID: idgen.NewString(), TenantID: idgen.NewString(), Type: principal.TypeUser, DataScope: principal.ScopeAll}
	h := &history{}
	use := biz.New(biz.Dependencies{Store: h, Clock: clk}, biz.Options{MaxListsPerTenant: 3, Retention: 30 * 24 * time.Hour})
	return principal.WithPrincipal(t.Context(), p), New(use, codec), h, clk
}

func TestOversizePages(t *testing.T) {
	ctx, s, h, clk := setup(t)
	raw := "[" + strings.Repeat("1,", 7998) + "1]"
	require.Equal(t, 15999, len(raw))
	for i := range 100 {
		created := clk.Now().Add(-time.Duration(i) * time.Second)
		id := idgen.NewV7At(created)
		h.commands = append(h.commands, biz.Command{
			Ref: biz.Ref{ID: id}, Mode: biz.Async, CreatedAt: created, State: biz.Succeeded,
			Type: biz.Set, Revision: 3, ParamsJSON: raw, OutputJSON: raw,
		})
		h.broadcasts = append(h.broadcasts, biz.Broadcast{Key: biz.Key{ID: id}, ContentJSON: raw, CreatedAt: created})
	}
	for _, method := range []string{"commands", "broadcasts"} {
		t.Run(method, func(t *testing.T) {
			h.queries = nil
			var token string
			var names []string
			for range 11 {
				if method == "commands" {
					resp, err := s.ListCommands(ctx, &commandv1.ListCommandsRequest{PageSize: 100, PageToken: token})
					require.NoError(t, err)
					require.Less(t, proto.Size(resp), 4<<20)
					for _, row := range resp.GetCommands() {
						names = append(names, row.GetName())
					}
					token = resp.GetNextPageToken()
				} else {
					resp, err := s.ListBroadcasts(ctx, &commandv1.ListBroadcastsRequest{PageSize: 100, PageToken: token})
					require.NoError(t, err)
					require.Less(t, proto.Size(resp), 4<<20)
					for _, row := range resp.GetBroadcasts() {
						names = append(names, row.GetName())
					}
					token = resp.GetNextPageToken()
				}
				if token == "" {
					break
				}
				clk.Advance(time.Second)
			}
			require.Empty(t, token)
			require.Len(t, names, 100)
			require.Greater(t, len(h.queries), 1)
			for i, name := range names {
				require.Equal(t, method+"/"+h.commands[i].ID.String(), name)
			}
			for i := range h.queries {
				require.Equal(t, h.queries[0].Until, h.queries[i].Until)
				require.Equal(t, h.queries[0].From, h.queries[i].From)
				if method == "commands" {
					require.Equal(t, 24*time.Hour, h.queries[i].Until.Sub(h.queries[i].From))
				}
			}
		})
	}
}

func TestFilter(t *testing.T) {
	id := idgen.New()
	var q biz.Query
	filter := `device="devices/` + id.String() + `" AND product="products/` + id.String() + `" AND mode="MODE_ASYNC" AND type="TYPE_PROPERTY_SET" AND state="STATE_SENT"`
	require.NoError(t, parseFilter(&q, filter, true))
	require.Equal(t, id, q.DeviceID)
	require.Equal(t, id, q.ProductID)
	require.Equal(t, biz.Async, q.Mode)
	require.Equal(t, biz.Set, q.Type)
	require.Equal(t, biz.Sent, q.State)
	require.NoError(t, parseFilter(&q, `product_key="a" AND create_time>"2026-12-01T00:00:00Z" AND create_time<="2026-12-01T01:00:00Z"`, false))
	require.True(t, q.ExcludeFrom)
	require.True(t, q.IncludeUntil)
	require.Equal(t, time.Hour, q.Until.Sub(q.From))
	invalid := []string{
		`product_key="abc"`, `device="products/bad"`, `mode="sync"`, `state="STATE_UNSPECIFIED"`,
		`state="STATE_SENT" AND state="STATE_CREATED"`, `created_by="user:1"`, `type="TYPE_NONE"`,
		`create_time="not-a-date"`, `create_time>"2026-12-01T00:00:00Z" AND create_time>"2026-12-01T01:00:00Z"`,
	}
	for _, raw := range invalid {
		require.Error(t, parseFilter(&biz.Query{}, raw, true), raw)
	}
	require.Error(t, parseFilter(&biz.Query{}, `mode="MODE_SYNC"`, false))
	ctx, s, _, _ := setup(t)
	_, err := s.ListCommands(ctx, &commandv1.ListCommandsRequest{Filter: `create_time>="2026-11-23T00:00:00Z"`})
	require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
	_, err = s.ListCommands(ctx, &commandv1.ListCommandsRequest{PageToken: "broken"})
	require.Error(t, err)
}

func FuzzFilter(f *testing.F) {
	for _, seed := range []string{"", `device="devices/123"`, `mode="MODE_SYNC"`, `create_time<"2026-11-01T00:00:00Z"`} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, filter string) {
		for _, commands := range []bool{true, false} {
			var q biz.Query
			if parseFilter(&q, filter, commands) == nil {
				if commands {
					require.Empty(t, q.ProductKey)
				} else {
					require.Empty(t, q.DeviceID)
					require.Empty(t, q.State)
				}
			}
		}
	})
}

func FuzzContent(f *testing.F) {
	for _, seed := range []string{"", "null", "1e555", " 5 ", `[{"a":"\u0000"}]`, `{"a":1,"a":2}`, `"\udfff"`, "\xff"} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		normalized := biz.RecordJSON(raw)
		require.LessOrEqual(t, len(normalized), 16000)
		v, err := value(normalized)
		require.NoError(t, err)
		require.NotNil(t, v)
		binary, err := proto.Marshal(v)
		require.NoError(t, err)
		var decoded structpb.Value
		require.NoError(t, proto.Unmarshal(binary, &decoded))
		require.True(t, proto.Equal(v, &decoded))
	})
}
