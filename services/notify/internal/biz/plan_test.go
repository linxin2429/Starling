package biz

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"

	"github.com/google/uuid"
)

func (f *fixture) RecipientsForPlan(ctx context.Context, t uuid.UUID,
	lookups []RecipientLookup,
) ([]LocalRecipient, error) {
	rows := make([]LocalRecipient, len(lookups))
	for i, q := range lookups {
		var err error
		if q.UserID != uuid.Nil {
			a := Actor{TenantID: t, UserID: q.UserID}
			rows[i].Preference, err = f.Preference(ctx, a)
			if err != nil {
				return nil, err
			}
			rows[i].Proof, err = f.Proof(ctx, a, q.Field)
			if err != nil && !errors.Is(err, ErrNotFound) {
				return nil, err
			}
		}
		rows[i].Denied, err = f.Denied(ctx, t, q.Kind, q.AddressHash)
		if err != nil {
			return nil, err
		}
	}
	return rows, nil
}

func (f *fixture) Reserve(ctx context.Context, t uuid.UUID, keys []BatchKey, limit int) ([]uuid.UUID, error) {
	groups := make([]uuid.UUID, len(keys))
	for i, k := range keys {
		id, err := f.reserve(ctx, t, k, limit)
		if err != nil {
			return nil, err
		}
		groups[i] = id
	}
	return groups, nil
}

func (f *fixture) InsertTargets(ctx context.Context, t uuid.UUID, targets []*Target) error {
	for _, target := range targets {
		if err := f.InsertTarget(ctx, t, target); err != nil {
			return err
		}
	}
	return nil
}

// 本人证明检查不能与其他用户混批。假时钟按每个受理推进，即便累计核验超过首份回源许可也能重新取证。
type planningAuthority struct {
	*fixture
	proofs, sources, recipients atomic.Int32
	revokeAfterPlan             bool
}

func (a *planningAuthority) Check(ctx context.Context, t uuid.UUID, g []Grant) ([]Grant, error) {
	if len(g) == 1 && g[0].Purpose == "SELF_ADDRESS_VERIFY" {
		a.proofs.Add(1)
		a.clock.Advance(4 * time.Millisecond)
	}
	return a.fixture.Check(ctx, t, g)
}

func (a *planningAuthority) Recipients(ctx context.Context, t uuid.UUID, s []Selector, field string, only []uuid.UUID) ([]Recipient, error) {
	a.recipients.Add(1)
	rows, err := a.fixture.Recipients(ctx, t, s, field, only)
	if err != nil {
		return nil, err
	}
	for i, r := range rows {
		rows[i].Address = r.UserID.String() + "@example.test"
	}
	return rows, nil
}

func (a *planningAuthority) Source(ctx context.Context, t uuid.UUID, in *Intent) (Evidence, error) {
	ev, err := a.fixture.Source(ctx, t, in)
	if a.sources.Add(1) > 1 && a.revokeAfterPlan {
		ev.Authorized = false
	}
	return ev, err
}

func TestFullRecipientSetRenewsBeforeFreeze(t *testing.T) {
	for _, tc := range []struct {
		name    string
		revoke  bool
		state   State
		pending int32
	}{
		{"renew", false, Processing, 500}, {"revoked", true, Suppressed, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			ch := f.publish(t, f.create(t, Channel, mailDefinition()))
			route := f.buildRoute(t, ch, 0, Selector{Kind: Role, ID: idgen.New()})
			f.users = nil
			for range 500 {
				id := idgen.New()
				f.users = append(f.users, id)
				f.prefs[id] = &Preference{UserID: id, Revision: 2, Subscriptions: []Subscription{
					{Category: CategoryAlarm, Channel: dispatch.SMTP, Enabled: true},
				}}
				proof := &Challenge{
					ID: idgen.New(), UserID: id, Field: "EMAIL", UserRevision: f.revision,
					VerifiedAt: f.clock.Now(), AddressHash: f.s.destination(f.editor.TenantID, "EMAIL", id.String()+"@example.test"),
					Subject: Grant{UserID: id, Purpose: "SELF_ADDRESS_VERIFY", TenantEpoch: 1, GrantEpoch: 2, PrincipalEpoch: 3},
				}
				f.proofs[proof.ID] = proof
			}
			auth := &planningAuthority{fixture: f, revokeAfterPlan: tc.revoke}
			f.s.auth = auth
			in := f.resolve(t, route)
			require.Equal(t, int32(1), auth.recipients.Load())
			require.Equal(t, int32(500), auth.proofs.Load())
			require.Equal(t, int32(2), auth.sources.Load())
			require.Equal(t, tc.state, f.results[in.ID].State)
			require.Equal(t, tc.pending, f.results[in.ID].Counts.Pending)
			require.Len(t, f.work, int(tc.pending))
			require.Len(t, f.jobs, 1)
			require.Equal(t, "PROBE", f.jobs[0].Purpose)
		})
	}
}

type simulatedClock struct {
	clock.Clock
	epoch, base time.Time
}

func (c simulatedClock) Now() time.Time { return c.base.Add(c.Since(c.epoch)) }

type groupAuthority struct {
	*fixture
	calls, selectors atomic.Int32
}

func (a *groupAuthority) Source(ctx context.Context, t uuid.UUID, in *Intent) (Evidence, error) {
	a.calls.Add(1)
	select {
	case <-ctx.Done():
		return Evidence{}, ctx.Err()
	case <-clock.Real().After(21 * time.Millisecond):
	}
	return a.fixture.Source(ctx, t, in)
}

func (a *groupAuthority) Recipients(ctx context.Context, t uuid.UUID, sel []Selector, field string, only []uuid.UUID) ([]Recipient, error) {
	a.selectors.Add(1)
	return a.fixture.Recipients(ctx, t, sel, field, only)
}

func TestFullBucketChecksEverySourceInTime(t *testing.T) {
	f := newFixture(t)
	route := f.inboxRoute(t, time.Minute)
	for range 50 {
		in := f.intent(route)
		in.BusinessKey = "alarm:" + in.ID.String()
		f.stage(t, in)
	}
	for range 50 {
		f.run(t)
	}
	require.Len(t, f.work, 1)
	f.clock.Advance(time.Minute)
	a := &groupAuthority{fixture: f}
	f.s.auth = a
	synctest.Test(t, func(t *testing.T) {
		clk := clock.Real()
		start := clk.Now()
		f.s.clock = simulatedClock{Clock: clk, epoch: start, base: f.clock.Now()}
		f.run(t)
		require.Less(t, clk.Since(start), time.Second)
	})
	require.Equal(t, int32(50), a.calls.Load())
	require.Equal(t, int32(1), a.selectors.Load())
	require.Len(t, f.messages, 1)
	require.Equal(t, "共 50 条", f.messages[0].Body)
}

func TestMergePartitionsFollowConfirmedScope(t *testing.T) {
	f := newFixture(t)
	route := f.inboxRoute(t, 5*time.Second)
	tenant := f.editor.TenantID
	n := Notification{Intent: *f.intent(route), Origin: Origin{EventType: "TRIGGER", MergeScope: idgen.NewString()}}
	n.BusinessKey = "alarm:" + n.ID.String()
	item := Target{
		ID: idgen.New(), DueAt: f.clock.Now(), ExpiresAt: n.ExpiresAt, Protocol: Inbox,
		Recipient: RecipientEvidence{UserID: f.editor.UserID, PreferenceRevision: 1, UserRevision: 1},
	}
	key := func() BatchKey { return f.s.bucket(tenant, &n, &item, &Snapshot{Route: route}) }
	first := key()
	require.True(t, first.Due.After(item.DueAt))
	n.BusinessKey = "alarm:" + idgen.NewString()
	require.Equal(t, first, key())
	n.EventType = "RECOVERY"
	require.NotEqual(t, first.Digest, key().Digest)
	n.EventType = "ESCALATE"
	require.NotEqual(t, first.Digest, key().Digest)
	n.EventType = "TRIGGER"
	n.Storm = true
	require.Equal(t, item.DueAt, key().Due)
	n.Storm = false
	n.ExternalDenied = true
	require.NotEqual(t, first.Digest, key().Digest)
	n.ExternalDenied = false
	item.Recipient.PreferenceRevision++
	require.NotEqual(t, first.Digest, key().Digest)
	item.Recipient.PreferenceRevision--
	item.Recipient.UserRevision++
	require.NotEqual(t, first.Digest, key().Digest)
	item.Recipient.UserRevision--
	item.Recipient.Matched = []Selection{{Index: 1}}
	require.NotEqual(t, first.Digest, key().Digest)
	item.Recipient.Matched = nil
	n.MergeScope = idgen.NewString()
	require.NotEqual(t, first.Digest, key().Digest)
	n.MergeScope = ""
	require.Equal(t, item.DueAt, key().Due)
}

func TestDistinctNotificationsWithoutMerge(t *testing.T) {
	f := newFixture(t)
	r := f.inboxRoute(t, 0)
	for range 10 {
		in := f.intent(r)
		in.BusinessKey = "alarm:" + in.ID.String()
		f.stage(t, in)
	}
	for range 10 {
		f.run(t)
	}
	require.Len(t, f.work, 10)
	for range 10 {
		f.run(t)
	}
	require.Len(t, f.messages, 10)
}

func TestRecoveryObservationsAreScoped(t *testing.T) {
	ctx, state := trackDependencies(t.Context())
	ObserveKeyAccess(ctx, nil)
	observeDependency(ctx, SourceAlarm, nil)
	observeDependency(ctx, "IAM", ErrDenied)
	require.Equal(t, []string{SourceAlarm, "KMS"}, HealthyDependencies(ctx))
	ObserveKeyAccess(ctx, ErrUnavailable)
	ObserveKeyAccess(ctx, nil)
	require.Equal(t, "KMS", state.failed)
	require.Equal(t, []string{SourceAlarm}, HealthyDependencies(ctx))
	require.Empty(t, HealthyDependencies(t.Context()))
	now := time.Unix(1798329600, 0)
	deadline(ctx, now.Add(time.Minute))
	deadline(ctx, now.Add(time.Second))
	deadline(ctx, now.Add(20*time.Second))
	require.Equal(t, now.Add(time.Second), state.retry(now, time.Minute))
}

func TestGrantCheckDeduplication(t *testing.T) {
	common := management(idgen.New(), "notify:channel:publish")
	common.TenantEpoch, common.GrantEpoch, common.PrincipalEpoch = 1, 2, 3
	checks := []Grant{common, common, common, common, common, common}
	checks[1].TenantEpoch++
	checks[2].GrantEpoch++
	checks[3].PrincipalEpoch++
	checks[4].Permissions = []string{"notify:template:publish"}
	checks[5].UserID = idgen.New()
	doubled := append([]Grant{common, common}, checks...)
	require.Equal(t, checks, distinctGrantChecks(doubled))
	require.Len(t, doubled, 8)
}
