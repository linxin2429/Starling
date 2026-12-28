package archive

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

type stored struct {
	rows    []Record
	digests []Digest
	visible uuid.UUID
	err     error
	last    DigestRead
	count   int
}

func (s *stored) Records(_ context.Context, r Read, _ query.Pending) ([]Record, error) {
	s.count++
	for i := range s.rows {
		if before(s.rows[i].Cursor, r.After) {
			return s.rows[i:min(i+r.Limit, len(s.rows))], s.err
		}
	}
	return nil, s.err
}

func (s *stored) Digests(_ context.Context, r DigestRead, _ query.Pending) ([]Digest, error) {
	s.last = r
	return s.digests, s.err
}

func (s *stored) Lookup(context.Context, query.Actor, []uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	panic("内部归档不使用弱读")
}

func (s *stored) CurrentTargets(_ context.Context, _ query.Actor, sel query.Selection) (query.TargetPage, error) {
	if !slices.Contains(sel.IDs, s.visible) {
		return query.TargetPage{}, nil
	}
	return query.TargetPage{Items: []query.Device{{Target: query.Target{DeviceID: s.visible, ProductID: idgen.New()}}}}, nil
}

func fixture(t *testing.T) (*stored, Service) {
	f := &stored{visible: idgen.New()}
	clk := clock.NewFake(time.Unix(86400, 0))
	executor := query.NewExecutor(8, 4, query.NewBreaker(query.BreakerOptions{Clock: clk, Failures: 3}), nil)
	t.Cleanup(executor.Close)
	v := query.NewVisibility(f, time.Second, clk)
	t.Cleanup(v.Close)
	q := &query.Service{Clock: clk, Visibility: v, Executor: executor}
	return f, Service{Query: q, Store: f, Proof: func(context.Context) (Proof, error) {
		return Proof{TrustedFrom: clk.Now().Add(-399 * 24 * time.Hour), Revision: 1}, nil
	}, Observe: func(context.Context, string) {}, Scanned: func(context.Context, string, int64) {}}
}

func TestListAuthorizationAndContinuation(t *testing.T) {
	f, svc := fixture(t)
	ctx := t.Context()
	filter := Filter{RuleID: idgen.New()}
	actor := query.Actor{TenantID: idgen.New(), Scope: query.Scope{RequireCurrent: true, DataScope: principal.ScopeSelf}}
	page := query.Page{Range: query.Range{Start: time.Unix(0, 0), End: time.Unix(86400, 0)}, Limit: 1}
	f.rows = make([]Record, 1005)
	for i := range f.rows {
		f.rows[i] = Record{Cursor: query.Cursor{TS: time.UnixMilli(10000 - int64(i)), MID: idgen.New()}, DeviceID: idgen.New()}
	}
	f.rows[1000].DeviceID = uuid.Nil
	f.rows[1001].DeviceID = f.visible
	f.rows[1001].Restricted = true
	f.rows[1002].DeviceID = f.visible
	f.rows[1003].DeviceID = f.visible
	got, err := svc.List(ctx, actor, filter, page)
	require.NoError(t, err)
	require.Empty(t, got.Items)
	require.Equal(t, f.rows[999].Cursor, got.Next)
	require.Equal(t, 10, f.count)
	page.After = got.Next
	got, err = svc.List(ctx, actor, filter, page)
	require.NoError(t, err)
	require.Equal(t, f.rows[1002].Cursor, got.Next)
	actor.Scope.DataScope = principal.ScopeAll
	page.Limit = 10
	got, err = svc.List(ctx, actor, filter, page)
	require.NoError(t, err)
	require.Equal(t, f.rows[1000:1004], got.Items)
	require.Empty(t, got.Next)
	f.err = biz.ErrUnavailable
	_, err = svc.List(ctx, actor, filter, page)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	actor.Scope.RequireCurrent = false
	_, err = svc.List(ctx, actor, filter, page)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
}

func TestCheckExactKeysAndDigestConflicts(t *testing.T) {
	f, svc := fixture(t)
	tenant, rule := idgen.New(), idgen.New()
	items := make([]CheckID, 4)
	for i := range items {
		items[i] = CheckID{ID: uint32(4 - i), Digest: Digest{
			Cursor: query.Cursor{TS: time.Unix(int64(i), 0), MID: idgen.New()},
			SHA256: strings.Repeat("a", 64),
		}}
	}
	f.digests = []Digest{items[3].Digest, items[0].Digest, items[1].Digest}
	f.digests[0].TS = items[2].TS
	f.digests[2].SHA256 = strings.Repeat("0", 64)
	got, err := svc.Check(t.Context(), tenant, rule, items)
	require.NoError(t, err)
	require.Equal(t, []Status{Match, Conflict, Missing, Conflict}, got)
	require.Equal(t, items[0].TS, f.last.Start)
	require.Equal(t, items[3].TS.Add(time.Millisecond), f.last.End)
	f.digests = append(f.digests, items[0].Digest)
	got, err = svc.Check(t.Context(), tenant, rule, items)
	require.NoError(t, err)
	require.Equal(t, Conflict, got[0])
	f.digests = append(f.digests, items[0].Digest)
	got, err = svc.Check(t.Context(), tenant, rule, items)
	require.NoError(t, err)
	require.Equal(t, []Status{Unknown, Unknown, Unknown, Unknown}, got)
	f.err = biz.ErrRateLimited
	_, err = svc.Check(t.Context(), tenant, rule, items)
	require.ErrorIs(t, err, biz.ErrRateLimited)
	for _, change := range []func(*CheckID){
		func(x *CheckID) { x.ID = items[1].ID }, func(x *CheckID) { x.ID = 101 }, func(x *CheckID) { x.MID = items[1].MID },
		func(x *CheckID) { x.TS = x.TS.Add(-time.Millisecond) }, func(x *CheckID) { x.SHA256 = "bad" },
	} {
		bad := slices.Clone(items)
		change(&bad[0])
		_, err = svc.Check(t.Context(), tenant, rule, bad)
		require.Error(t, err)
	}
}

func TestArchiveRecoveryNeverSignalsLoss(t *testing.T) {
	at := time.Unix(1, 0).UTC()
	items := []CheckID{{ID: 1, Digest: Digest{Cursor: query.Cursor{TS: at, MID: idgen.New()}, SHA256: strings.Repeat("a", 64)}}}
	ready := Proof{TrustedFrom: at, Revision: 1}
	restoring := Proof{TrustedFrom: at, Revision: 2, Recovering: true}
	restored := Proof{TrustedFrom: at, Revision: 3}
	lost := Proof{TrustedFrom: at.Add(time.Millisecond), Revision: 3}
	for _, tc := range []struct {
		name          string
		first, second Proof
		err           error
		want          Status
	}{
		{"verified_absent", ready, ready, nil, Missing},
		{"unknown_guard", Proof{}, ready, nil, Unknown},
		{"recovery", restoring, restoring, nil, Unknown},
		{"changed_while_reading", ready, restoring, nil, Unknown},
		{"intervening_repair", ready, restored, nil, Unknown},
		{"older_than_retention", lost, lost, nil, Unknown},
		{"guard_offline", ready, ready, biz.ErrUnavailable, Unknown},
		{"confirmed_after_restore", restored, restored, nil, Missing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, svc := fixture(t)
			reads := 0
			svc.Proof = func(context.Context) (Proof, error) {
				reads++
				if reads == 1 {
					return tc.first, tc.err
				}
				return tc.second, tc.err
			}
			got, err := svc.Check(t.Context(), idgen.New(), idgen.New(), items)
			require.NoError(t, err)
			require.Equal(t, []Status{tc.want}, got)
		})
	}
	_, svc := fixture(t)
	svc.Proof = nil
	got, err := svc.Check(t.Context(), idgen.New(), idgen.New(), items)
	require.NoError(t, err)
	require.Equal(t, []Status{Unknown}, got)
}
