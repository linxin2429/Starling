package service

import (
	"crypto/rand"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

func testPageRequest() *datav1.ListEventLogsRequest {
	return &datav1.ListEventLogsRequest{
		Parent:    "devices/" + idgen.NewString(),
		StartTime: timestamppb.New(time.Unix(100, 1)), EndTime: timestamppb.New(time.Unix(200, 0)),
	}
}

func TestQueryPageIsolationAndSize(t *testing.T) {
	_, err := NewQueryService(nil, QueryOptions{})
	require.Error(t, err)
	s, err := NewQueryService(nil, QueryOptions{Key: rand.Text() + rand.Text()})
	require.NoError(t, err)
	r := testPageRequest()
	actor := query.Actor{TenantID: idgen.New()}
	const kind = "event_log"
	p, err := s.resolvePage(actor, r, kind, "temp")
	require.NoError(t, err)
	require.Equal(t, 100001, int(p.Start.UnixMilli()))
	require.Equal(t, 20, p.Limit)
	require.False(t, p.Ascending)
	body := strings.Repeat("x", 1024)
	items := make([]*datav1.EventLog, 5)
	for i := range items {
		items[i] = &datav1.EventLog{Mid: idgen.NewString(), EventTime: timestamppb.New(time.Unix(190-int64(i), 0)), ParamsJson: body}
	}
	at := func(i int) query.Cursor {
		return query.Cursor{MID: uuid.MustParse(items[i].Mid), TS: items[i].EventTime.AsTime()}
	}
	const budget = 2300
	page, token, err := p.finish(items, true, budget, at)
	require.NoError(t, err)
	require.NotEmpty(t, token)
	size := func(n int) int {
		return proto.Size(&datav1.ListEventLogsResponse{EventLogs: items[:n], NextPageToken: token})
	}
	require.LessOrEqual(t, size(len(page)), budget)
	require.Greater(t, size(len(page)+1), budget)
	r.PageToken = token
	next, err := s.resolvePage(actor, r, kind, "temp")
	require.NoError(t, err)
	require.Equal(t, at(len(page)-1), next.After)
	_, err = s.resolvePage(actor, r, kind, "other")
	require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	_, err = s.resolvePage(query.Actor{TenantID: idgen.New()}, r, kind, "temp")
	require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	_, err = s.resolvePage(actor, r, "raw", "temp")
	require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	r.SortDirection = datav1.SortDirection_SORT_DIRECTION_ASCENDING
	_, err = s.resolvePage(actor, r, kind, "temp")
	require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
	page, token, err = p.finish(items, false, 1, at)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.NotEmpty(t, token)
	page, token, err = p.finish(items, false, 1<<20, at)
	require.NoError(t, err)
	require.Len(t, page, 5)
	require.Empty(t, token)
	for _, pos := range []pagination.Position{
		{Offset: 1}, {Keyset: []string{"1", "2"}}, {Keyset: []string{"100001", "junk"}}, {Keyset: []string{"x"}},
	} {
		require.ErrorIs(t, p.cursor(pos), pagination.ErrInvalidPageToken)
	}
}

func FuzzQueryPageToken(f *testing.F) {
	s, err := NewQueryService(nil, QueryOptions{Key: strings.Repeat("k", 32)})
	require.NoError(f, err)
	r := testPageRequest()
	actor := query.Actor{TenantID: idgen.New()}
	p, err := s.resolvePage(actor, r, "event_log")
	require.NoError(f, err)
	mid := idgen.NewString()
	token, err := p.codec.NextKeyset(true, []string{"100001", mid}, p.filter)
	require.NoError(f, err)
	f.Add(token, "100001", mid)
	f.Add("", "100000", mid)
	f.Add("!", "200000", "bad")
	f.Fuzz(func(t *testing.T, token, ts, id string) {
		req := &datav1.ListEventLogsRequest{Parent: r.Parent, StartTime: r.StartTime, EndTime: r.EndTime, PageToken: token}
		checked, err := s.resolvePage(actor, req, "event_log")
		if token != "" && err == nil && (checked.After.MID == uuid.Nil || checked.After.TS.Before(p.Start) || !checked.After.TS.Before(p.End)) {
			t.Fatal("令牌未按指定查询范围验证")
		}
		page := p
		if err := page.cursor(pagination.Position{Keyset: []string{ts, id}}); err == nil {
			value, e := strconv.ParseInt(ts, 10, 64)
			if e != nil || value < 100001 || value >= 200000 || page.After.MID == uuid.Nil {
				t.Fatal("游标越界")
			}
		}
	})
}
