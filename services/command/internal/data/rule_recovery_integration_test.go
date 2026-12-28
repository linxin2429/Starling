//go:build integration

package data

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// faultStore 切断写前事务回执、写后事务或结果提交回执。任何能走到下游的状态都已真实提交到 PG。
type faultStore struct {
	biz.Store
	point       string
	interrupted bool
	writes      *atomic.Int32
}

func (s *faultStore) Change(ctx context.Context, ref biz.Ref, mutate func(*biz.Change) error) (biz.Command, error) {
	if s.point == "afterWrite" && s.writes.Load() != 0 {
		s.interrupted = true
		return biz.Command{}, biz.ErrUnavailable
	}
	c, err := s.Store.Change(ctx, ref, mutate)
	if err != nil {
		return biz.Command{}, err
	}
	if (s.point == "lostSendingCommit" && c.Rule.State == biz.RuleSending) ||
		(s.point == "lostResultCommit" && c.Rule.State == biz.RuleWritten) {
		s.interrupted = true
		return biz.Command{}, biz.ErrUnavailable
	}
	return c, nil
}

type wireFixture struct {
	biz.Products
	biz.Sessions
	biz.Queue
	biz.Outbound
	receive                         func(biz.Command)
	clock                           *clock.Fake
	product                         uuid.UUID
	calls, frames, permits, lookups atomic.Int32
	point                           string
}

func (w *wireFixture) New() uuid.UUID { return idgen.NewV7At(w.clock.Now()) }

func (w *wireFixture) Current(_ context.Context, key biz.Key) (biz.Product, error) {
	return biz.Product{
		Key: key, ProductKey: "p123456789", ModelVersion: 1, Subscriptions: []string{"ctrl/+"},
	}, nil
}

func (w *wireFixture) Lookup(context.Context, biz.Command) (biz.Session, error) {
	return biz.Session{Node: "node", Epoch: int64(w.lookups.Add(1))}, nil
}

func (*wireFixture) Remove(context.Context, biz.Key, []uuid.UUID) error { return nil }

func (w *wireFixture) Target(context.Context, biz.Key) (biz.Device, error) {
	return biz.Device{ProductID: w.product, Name: "dev1"}, nil
}

func (w *wireFixture) Permit(context.Context, biz.Command) (biz.DispatchPermit, error) {
	w.permits.Add(1)
	return biz.DispatchPermit{Until: w.clock.Now().Add(time.Second), CanDispatch: func() bool { return true }}, nil
}

func (w *wireFixture) Send(_ context.Context, _ biz.Session, c biz.Command, _ time.Time) biz.Outcome {
	if w.calls.Add(1) == 1 && w.point == "noResponders" {
		return biz.Outcome{Result: biz.Transient, RetryOnce: true}
	}
	w.frames.Add(1)
	if w.receive != nil {
		w.receive(c)
	}
	if w.point == "lostAck" {
		return biz.Outcome{Result: biz.Unknown, RetryOnce: true}
	}
	return biz.Outcome{Result: biz.Written}
}

func (f *setup) ruleWriteRecovery(t *testing.T) {
	for _, tc := range []struct {
		point         string
		calls, frames int32
		state         biz.WriteState
	}{
		{"lostSendingCommit", 0, 0, biz.RuleUnknown},
		{"afterWrite", 1, 1, biz.RuleUnknown},
		{"lostResultCommit", 1, 1, biz.RuleWritten},
		{"lostAck", 1, 1, biz.RuleUnknown},
		{"noResponders", 2, 1, biz.RuleWritten},
	} {
		t.Run(tc.point, func(t *testing.T) {
			ctx, c, req := seedRule(t, f.now)
			w := &wireFixture{clock: clock.NewFake(f.now), product: c.ProductID, point: tc.point}
			in, catalog := messageInput(t, c, req, false)
			s := &faultStore{Store: f.r, point: w.point, writes: &w.calls}
			opts := biz.Options{DefaultTTL: time.Hour, DispatchTTL: time.Second, MaxAttempts: 4}
			deps := biz.Dependencies{
				RuleExternal: func(id uuid.UUID) bool { return id == c.TenantID },
				Queue:        w, Sessions: w, Outbound: w, Products: w, Rules: w, Targets: catalog,
				Store: s, Metrics: f.r.events.metrics, Clock: w.clock, IDs: w,
			}
			original, err := biz.New(deps, opts).IssueRuleCommand(ctx, in)
			assertOK(t, err)
			require.Equal(t, tc.point != "lostAck" && tc.point != "noResponders", s.interrupted)
			w.clock.Advance(11 * time.Second)
			// 另一代会话，两组重新构造的仓储并发接管复核、重投和超时扫尾，不能再次发送。
			w.lookups.Add(1)
			replicas := make([]*biz.UseCase, 0, 2)
			for range 2 {
				deps.Store = NewRepository(f.r.pools, w.clock, w, f.r.events)
				replicas = append(replicas, biz.New(deps, opts))
			}
			recoverAcrossReplicas(ctx, t, replicas, original)
			got, err := replicas[1].IssueRuleCommand(ctx, in)
			assertOK(t, err)
			require.Equal(t, original.ID, got.ID)
			require.Equal(t, tc.state, got.Rule.State)
			require.Equal(t, tc.state == biz.RuleUnknown, got.DeliveryUnconfirmed())
			require.Empty(t, got.Rule.ReviewAt)
			require.Equal(t, tc.calls, w.calls.Load())
			require.Equal(t, tc.frames, w.frames.Load())
			require.Equal(t, max(int32(1), tc.calls), w.permits.Load())
			require.Equal(t, int64(w.permits.Load()), got.Rule.Generation)
		})
	}
}

func recoverAcrossReplicas(ctx context.Context, t *testing.T, replicas []*biz.UseCase, c biz.Command) {
	t.Helper()
	var group sync.WaitGroup
	results := make(chan error, 3*len(replicas))
	for _, u := range replicas {
		group.Go(func() {
			results <- u.ReviewRule(ctx, c.Ref)
			results <- u.Redispatch(ctx, c.Ref)
			_, err := u.Fire(ctx, biz.Intent{TenantID: c.TenantID, Key: c.ID.String(), Kind: biz.TimerRetry, Version: max(1, c.Attempts)})
			results <- err
		})
	}
	group.Wait()
	close(results)
	for err := range results {
		assertOK(t, err)
	}
}

func messageInput(t *testing.T, c biz.Command, req biz.Request, dangerous bool) (biz.RuleInput, *rulecommand.Catalog) {
	t.Helper()
	approved := rulecommand.Target{
		TenantID: c.TenantID.String(), ProductID: c.ProductID.String(), ModelVersion: 1, Kind: "message",
		Identifier: "ctrl/on", Risk: "normal", EvidenceSHA256: strings.Repeat("a", 64),
	}
	if dangerous {
		approved.Risk, approved.DedupKey = "dangerous", "action_id"
		approved.DedupRetention, approved.RetryHorizon = 24*time.Hour, time.Hour
	}
	catalog, err := (rulecommand.Targets{Revision: 2, Entries: []rulecommand.Target{approved}}).Compile()
	require.NoError(t, err)
	a, err := catalog.Check(rulecommand.Selection{
		TenantID: approved.TenantID, ProductID: approved.ProductID,
		ModelVersion: 1, Kind: approved.Kind, Identifiers: []string{approved.Identifier},
	})
	require.NoError(t, err)
	action := *c.Rule
	action.Grant.TargetPolicyDigest = a.Digest
	action.Grant.RequiredPermissions[0] = "command:message:send"
	in := biz.Input{Request: req, DeviceID: c.DeviceID, Kind: biz.Custom, Path: "ctrl/on", Payload: []byte("on"), QoS: new(int32)}
	if dangerous {
		in.QoS = new(int32(1))
		in.Payload = []byte(`{"action_id":"` + action.ActionID.String() + `","add":1}`)
	}
	return biz.RuleInput{Input: in, TenantID: c.TenantID, Action: action}, catalog
}
