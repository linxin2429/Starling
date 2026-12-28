package biz

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/rollout"
)

func TestRuleTenantRollout(t *testing.T) {
	t.Parallel()
	ctx := ruleContext(t)
	r := newRuleFixture(t, Set)
	a, b := r.intent.TenantID, idgen.New()
	gate, err := (rollout.Config{Internal: a.String() + "," + b.String(), External: a.String()}).Compile("prod")
	require.NoError(t, err)
	r.RuleExternal = gate.External
	unapproved := r.intent
	unapproved.TenantID = b
	_, err = r.IssueRuleCommand(ctx, unapproved)
	require.ErrorIs(t, err, ErrDenied)
	require.Zero(t, r.targets)
	require.Empty(t, r.sent)
	r.RuleExternal = nil
	_, err = r.IssueRuleCommand(ctx, r.intent)
	require.ErrorIs(t, err, ErrDenied)
	require.Equal(t, uuid.Nil, r.store.row.ID)
	r.RuleExternal = gate.External
	c := r.issue(t)
	require.Len(t, r.sent, 1)

	r.RuleExternal = rollout.Gate{}.External
	got, err := r.GetRuleCommand(ctx, a, c.Rule.ActionID)
	require.NoError(t, err)
	require.Equal(t, c.ID, got.ID)
	require.Equal(t, c.ID, r.issue(t).ID)
	require.Len(t, r.sent, 1)
	_, err = r.GetRuleCommand(ctx, b, c.Rule.ActionID)
	require.ErrorIs(t, err, ErrCommandNotFound)
	r.intent.Hash[0]++
	_, err = r.IssueRuleCommand(ctx, r.intent)
	require.ErrorIs(t, err, ErrConflict)
}

func TestRuleRolloutNeverSubstitutesApproval(t *testing.T) {
	t.Parallel()
	r := newRuleFixture(t, Custom)
	g, err := (rollout.Config{Internal: "*", External: "*"}).Compile("test")
	require.NoError(t, err)
	r.RuleExternal = g.External
	r.Targets = nil
	_, err = r.IssueRuleCommand(ruleContext(t), r.intent)
	require.ErrorIs(t, err, ErrRuleUnsafe)
	require.Empty(t, r.sent)
	require.Zero(t, r.permits)
	require.Equal(t, uuid.Nil, r.store.row.ID)
}

func TestRuleRolloutPreventsInFlightWrite(t *testing.T) {
	t.Parallel()
	t.Run("before acceptance", func(t *testing.T) {
		r := newRuleFixture(t, Set)
		r.RuleExternal = func(uuid.UUID) bool { return r.targets == 0 }
		_, err := r.IssueRuleCommand(ruleContext(t), r.intent)
		require.ErrorIs(t, err, ErrDenied)
		require.Equal(t, uuid.Nil, r.store.row.ID)
		require.Empty(t, r.sent)
	})
	for _, tc := range []struct {
		name string
		open func(*ruleFixture) bool
	}{
		{"before permit", func(r *ruleFixture) bool { return r.store.row.Rule == nil }},
		{"before sending", func(r *ruleFixture) bool { return r.checks == 0 }},
		{"after sending marker", func(r *ruleFixture) bool {
			return r.store.row.Rule == nil || r.store.row.Rule.State != RuleSending
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRuleFixture(t, Set)
			r.RuleExternal = func(uuid.UUID) bool { return tc.open(r) }
			c := r.issue(t)
			require.Equal(t, Failed, c.State)
			require.Equal(t, ErrRuleRevoked.Reason(), c.ErrorReason)
			require.False(t, c.DeliveryUnconfirmed())
			require.Empty(t, r.sent)
		})
	}
	t.Run("confirmed no responder", func(t *testing.T) {
		r := newRuleFixture(t, Set)
		r.pending = func(Command) Outcome {
			r.RuleExternal = nil
			return Outcome{Result: Transient, RetryOnce: true}
		}
		c := r.issue(t)
		require.Equal(t, Failed, c.State)
		require.Len(t, r.sent, 1)
		require.Equal(t, 1, r.permits)
		require.False(t, c.DeliveryUnconfirmed())
	})
}

func TestRuleRolloutOfflineReview(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		resume, revoke bool
		want           State
	}{
		{"resume", true, false, Sent},
		{"resume after revocation", true, true, Failed},
		{"expire while paused", false, false, Expired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRuleFixture(t, Set)
			ctx := ruleContext(t)
			online := r.session
			r.session = Session{}
			c := r.issue(t)
			require.Equal(t, Queued, c.State)
			r.session = online
			allowed := r.RuleExternal
			r.RuleExternal = nil
			require.NoError(t, r.resend(ctx, c.device(), uuid.Nil, r.session.Epoch))
			require.NoError(t, r.ReviewResend(ctx, r.store.page.Ref))
			require.Equal(t, 1, r.permits, "离线入队前须强复核，暂停后不能再申请许可")
			require.Empty(t, r.sent)
			paused := r.issue(t)
			require.Equal(t, Queued, paused.State)
			require.Equal(t, c.Deadline, paused.Deadline)
			require.Empty(t, paused.DispatchUntil)
			require.True(t, paused.Rule.ReviewAt.After(r.clk.Now()))
			if tc.resume {
				r.RuleExternal = allowed
				r.clk.Advance(lease)
			} else {
				r.clk.Advance(2 * time.Hour)
			}
			if tc.revoke {
				r.authorityErr = ErrRuleRevoked
			}
			require.NoError(t, r.ReviewRule(ctx, c.Ref))
			require.NoError(t, r.ReviewResend(ctx, r.store.page.Ref))
			current := r.issue(t)
			require.Equal(t, tc.want, current.State)
			require.Equal(t, c.ID, current.ID)
			if tc.want == Sent {
				require.Len(t, r.sent, 1)
			} else {
				require.Empty(t, r.sent)
			}
		})
	}
}

func TestRuleRolloutUnknownReconciles(t *testing.T) {
	t.Parallel()
	r := newRuleFixture(t, Custom)
	ctx := ruleContext(t)
	r.pending = func(Command) Outcome { return Outcome{Result: Unknown} }
	c := r.issue(t)
	require.True(t, c.DeliveryUnconfirmed())
	r.RuleExternal = nil
	require.NoError(t, r.ReviewRule(ctx, c.Ref))
	require.NoError(t, r.Receive(ctx, Feedback{Device: c.device(), MessageID: c.ID.String(), At: r.clk.Now()}, nil))
	got := r.issue(t)
	require.Equal(t, c.ID, got.ID)
	require.Equal(t, RuleWritten, got.Rule.State)
	require.False(t, got.DeliveryUnconfirmed())
	require.Equal(t, Succeeded, got.State)
	require.Len(t, r.sent, 1)
}
