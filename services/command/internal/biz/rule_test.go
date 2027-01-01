package biz

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rulecommand"
)

func (s *memoryStore) RuleCommand(_ context.Context, tenant, action, request uuid.UUID) (Command, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.row
	if c.Rule != nil && c.TenantID == tenant && (c.Rule.ActionID == action || c.Rule.RequestID == request) {
		return c, nil
	}
	return Command{}, nil
}

type ruleFixture struct {
	*fixture
	intent                   RuleInput
	authorityErr             error
	targets, permits, checks int
	allowed                  func() bool
}

func (r *ruleFixture) Target(ctx context.Context, k Key) (Device, error) {
	r.targets++
	return r.Resolve(ctx, nil, k)
}

func (r *ruleFixture) Permit(_ context.Context, c Command) (DispatchPermit, error) {
	r.permits++
	if r.store.row.Rule == nil || r.store.row.Rule.RequestHash != c.Rule.RequestHash {
		return DispatchPermit{}, ErrRuleRevoked
	}
	return DispatchPermit{Until: r.clk.Now().Add(time.Second), CanDispatch: func() bool {
		r.checks++
		return r.allowed == nil || r.allowed()
	}}, r.authorityErr
}

func newRuleFixture(t *testing.T, kind Kind, features ...string) *ruleFixture {
	t.Helper()
	r := &ruleFixture{fixture: newFixture(t)}
	r.Rules = r
	r.RuleExternal = func(id uuid.UUID) bool { return id == r.product.TenantID }
	r.opts.DispatchTTL = time.Second
	r.opts.RuleRetention = 30 * 24 * time.Hour
	if len(features) > 0 && features[0] == "raw" {
		r.product.Raw, r.product.ScriptVersion = true, 2
		r.Encoder = r
	}
	in := r.input
	in.Kind = kind
	in.Request = Request{ID: uuid.New(), Hash: [32]byte{99}, Method: "IssueRuleCommand"}
	op, identifier := "set", "light"
	switch kind {
	case Custom:
		op, identifier = "message", "ctrl/on"
		in.Path = identifier
		in.Payload = []byte("on")
	case Invoke:
		op, identifier = "invoke", "start"
		in.ServiceID = identifier
		in.Params = []byte("{}")
	default:
		require.Equal(t, Set, kind)
	}
	approved := rulecommand.Target{
		TenantID: r.product.TenantID.String(), ProductID: r.product.ID.String(), Kind: op, Identifier: identifier,
		ModelVersion: r.product.ModelVersion, ScriptVersion: r.product.ScriptVersion,
		Risk: "normal", EvidenceSHA256: strings.Repeat("1", 64),
	}
	if len(features) > 0 && features[0] == "dangerous" {
		approved.Risk, approved.DedupKey = "dangerous", "device_message_id"
		if kind == Custom {
			approved.DedupKey = "action_id"
		}
		approved.DedupRetention, approved.RetryHorizon = 48*time.Hour, 24*time.Hour
	}
	targets := rulecommand.Targets{Revision: 1, Entries: []rulecommand.Target{approved}}
	selection := rulecommand.Selection{
		TenantID: approved.TenantID, ProductID: approved.ProductID, ModelVersion: approved.ModelVersion,
		ScriptVersion: approved.ScriptVersion, Kind: op, Identifiers: []string{identifier},
	}
	var err error
	r.Targets, err = targets.Compile()
	require.NoError(t, err)
	digest, err := targets.Approve(selection)
	require.NoError(t, err)
	r.intent = RuleInput{Input: in, TenantID: r.product.TenantID, Action: RuleAction{
		RuleID: idgen.New(), VersionID: idgen.New(), ActionID: idgen.New(),
		RootMID: idgen.New(), CausationMID: idgen.New(), Hop: 2, IssuedAt: r.clk.Now(), ExpireAt: r.clk.Now().Add(time.Hour),
		Grant: RuleGrant{
			AuthorizerID: idgen.New(), TenantEpoch: 3, PrincipalEpoch: 4, GrantEpoch: 5, MembershipDigest: [32]byte{1},
			ProductID: r.product.ID, ModelVersion: r.product.ModelVersion, ScriptVersion: r.product.ScriptVersion,
			RequiredPermissions: controlPermissions(kind), TargetPolicyRevision: 1, TargetPolicyDigest: digest,
		},
	}}
	return r
}

func ruleContext(t *testing.T) context.Context {
	t.Helper()
	return principal.WithPrincipal(t.Context(), &principal.Principal{Type: principal.TypeService, ID: "rule"})
}

func (r *ruleFixture) issue(t *testing.T) Command {
	t.Helper()
	c, err := r.IssueRuleCommand(ruleContext(t), r.intent)
	require.NoError(t, err)
	require.Equal(t, RuleCreator, c.Creator)
	return c
}

func TestRuleUnknownNoRetry(t *testing.T) {
	r := newRuleFixture(t, Custom)
	r.pending = func(c Command) Outcome {
		require.True(t, c.DeliveryUnconfirmed())
		require.Equal(t, RuleSending, r.store.row.Rule.State)
		require.Equal(t, sha256.Sum256(c.Payload), c.Rule.PayloadDigest)
		return Outcome{Result: Unknown, RetryOnce: true}
	}
	c := r.issue(t)
	require.Equal(t, RuleUnknown, c.Rule.State)
	require.True(t, c.DeliveryUnconfirmed())
	require.Equal(t, int64(1), c.Rule.Generation)
	require.Empty(t, c.Rule.ReviewAt)
	require.Empty(t, r.store.intents)
	require.Empty(t, r.queue.entries)
	require.Equal(t, c.ID, r.issue(t).ID)
	ctx := ruleContext(t)
	for range 2 {
		require.NoError(t, r.Redispatch(ctx, c.Ref))
		_, err := r.Fire(ctx, Intent{TenantID: c.TenantID, Kind: TimerRetry, Version: c.Attempts, Key: c.ID.String()})
		require.NoError(t, err)
		require.NoError(t, r.resend(ctx, c.device(), uuid.Nil, r.session.Epoch))
		require.NoError(t, r.ReviewRule(ctx, c.Ref))
	}
	require.Len(t, r.sent, 1)
	require.Equal(t, 1, r.permits)
	r.clk.Advance(2 * time.Hour)
	require.NoError(t, r.Expire(ctx, c.Ref, Async))
	expired := r.issue(t)
	require.Equal(t, Expired, expired.State)
	require.True(t, expired.DeliveryUnconfirmed())
	require.Equal(t, expired.Revision, expired.TerminalRevision)
	r.clk.Advance(time.Second)
	require.NoError(t, r.Receive(ctx, Feedback{Device: c.device(), MessageID: c.ID.String(), At: r.clk.Now()}, nil))
	late := r.issue(t)
	require.False(t, late.DeliveryUnconfirmed())
	require.Equal(t, RuleWritten, late.Rule.State)
	require.Equal(t, Expired, late.State)
	require.Equal(t, expired.TerminalRevision, late.TerminalRevision)
	require.Equal(t, expired.FinishedAt, late.FinishedAt)
	require.Greater(t, late.Revision, expired.Revision)
}

func TestRuleRefreshAndReview(t *testing.T) {
	for _, tc := range []struct {
		name  string
		deny  error
		first Outcome
		state State
		sends int
	}{
		{"confirmed no responders", nil, Outcome{Result: Transient, RetryOnce: true}, Sent, 2},
		{"revoked on refresh", ErrRuleRevoked, Outcome{Result: Transient, RetryOnce: true}, Failed, 1},
		{"device reconnected", nil, Outcome{Result: NoSession}, Sent, 2},
		{"revoked offline", ErrRuleRevoked, Outcome{Result: NoSession}, Failed, 1},
		{"recovered timer", nil, Outcome{Result: NotSubscribed}, Sent, 2},
		{"epoch rollback", ErrEpochRegression, Outcome{Result: RateLimitedAck}, Failed, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRuleFixture(t, Set, "dangerous")
			r.product.Numeric = true
			r.pending = func(c Command) Outcome {
				require.Equal(t, RuleSending, c.Rule.State)
				if len(r.sent) == 1 {
					r.authorityErr = tc.deny
					return tc.first
				}
				require.Equal(t, r.sent[0].Payload, c.Payload)
				require.Equal(t, r.sent[0].ID, c.ID)
				require.Equal(t, "456", c.MessageID())
				return Outcome{Result: Written}
			}
			c := r.issue(t)
			ctx := ruleContext(t)
			if c.State == Queued {
				require.Equal(t, RuleReady, c.Rule.State)
				require.False(t, c.DeliveryUnconfirmed())
				if tc.first.Result == NoSession {
					require.NoError(t, r.resend(ctx, c.device(), uuid.Nil, r.session.Epoch))
				} else {
					require.NotEmpty(t, r.store.intents)
					_, err := r.Fire(ctx, r.store.intents[0])
					require.NoError(t, err)
				}
				require.Equal(t, 1, r.permits, "提示处理不能执行反向 RPC")
				if tc.first.Result == NoSession {
					require.Equal(t, c.ID, r.store.page.Start)
					require.NoError(t, r.ReviewResend(ctx, r.store.page.Ref))
				} else {
					require.NotEmpty(t, r.store.row.Rule.ReviewAt)
					require.NoError(t, r.ReviewRule(ctx, c.Ref))
				}
				c = r.issue(t)
			}
			require.Equal(t, tc.state, c.State)
			require.False(t, c.DeliveryUnconfirmed())
			require.Len(t, r.sent, tc.sends)
			require.Equal(t, int64(tc.sends), c.Rule.Generation)
			require.Equal(t, 2, r.permits)
			if tc.deny != nil {
				require.Equal(t, ErrRuleRevoked.Reason(), c.ErrorReason)
				require.Equal(t, c.Revision, c.TerminalRevision)
			}
		})
	}
}

// 两次都确定未写出时动作回到可写出状态，不留投递未知标记。恢复后以新的写出代次只写出一次。
func TestRuleUnsentTwice(t *testing.T) {
	r := newRuleFixture(t, Set)
	r.pending = func(Command) Outcome {
		if len(r.sent) <= 2 {
			return Outcome{Result: Transient, RetryOnce: true}
		}
		return Outcome{Result: Written}
	}
	c := r.issue(t)
	require.Len(t, r.sent, 2)
	require.Equal(t, Queued, c.State)
	require.Equal(t, RuleReady, c.Rule.State)
	require.Equal(t, int64(2), c.Rule.Generation)
	require.False(t, c.DeliveryUnconfirmed())
	ctx := ruleContext(t)
	require.Len(t, r.store.intents, 1)
	_, err := r.Fire(ctx, r.store.intents[0])
	require.NoError(t, err)
	for range 2 {
		require.NoError(t, r.ReviewRule(ctx, c.Ref))
	}
	c = r.issue(t)
	require.Equal(t, Sent, c.State)
	require.Equal(t, RuleWritten, c.Rule.State)
	require.Equal(t, int64(3), c.Rule.Generation)
	require.Equal(t, 3, r.permits)
	require.Len(t, r.sent, 3)
}

func TestRuleInvalidIntent(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*ruleFixture)
		want   error
	}{
		{"stale", func(r *ruleFixture) { r.intent.Action.IssuedAt = r.clk.Now().Add(-8 * 24 * time.Hour) }, nil},
		{"future", func(r *ruleFixture) { r.intent.Action.IssuedAt = r.clk.Now().Add(time.Second) }, nil},
		{"short", func(r *ruleFixture) { r.intent.Action.ExpireAt = r.clk.Now().Add(9 * time.Second) }, nil},
		{"wrong epoch grant", func(r *ruleFixture) { r.intent.Action.Grant.RequiredPermissions = nil }, ErrRuleRevoked},
		{"missing model", func(r *ruleFixture) { r.product.ModelVersion++ }, ErrRuleRevoked},
		{"disabled", func(r *ruleFixture) { r.resolveErr = ErrRuleRevoked }, ErrRuleRevoked},
		{"device rpc failure", func(r *ruleFixture) { r.resolveErr = errors.New("device") }, ErrUnavailable},
		{"wrong product", func(r *ruleFixture) { r.product.ID = idgen.New() }, ErrRuleRevoked},
		{"wrong policy revision", func(r *ruleFixture) { r.intent.Action.Grant.TargetPolicyRevision++ }, ErrRuleUnsafe},
		{"unsafe", func(r *ruleFixture) { r.Targets = nil }, ErrRuleUnsafe},
		{"unwritable", func(r *ruleFixture) { r.intent.Properties["rpm"] = []byte("100") }, ErrParameter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRuleFixture(t, Set)
			tc.change(r)
			_, err := r.IssueRuleCommand(ruleContext(t), r.intent)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
			} else {
				require.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument))
			}
			require.Empty(t, r.store.row)
			require.Empty(t, r.sent)
		})
	}
}

func TestRuleRequestAuthority(t *testing.T) {
	r := newRuleFixture(t, Custom, "dangerous")
	_, err := r.IssueRuleCommand(r.asUser(t), r.intent)
	require.ErrorIs(t, err, ErrDenied)
	_, err = r.IssueRuleCommand(ruleContext(t), r.intent)
	require.ErrorIs(t, err, ErrRuleUnsafe)
	r.intent.Payload = []byte(`{"action_id":"` + r.intent.Action.ActionID.String() + `"}`)
	c := r.issue(t)
	require.Equal(t, RuleWritten, c.Rule.State)
	_, err = r.GetRuleCommand(r.asUser(t), c.TenantID, c.Rule.ActionID)
	require.ErrorIs(t, err, ErrDenied)
	_, err = r.GetRuleCommand(ruleContext(t), idgen.New(), c.Rule.ActionID)
	require.ErrorIs(t, err, ErrCommandNotFound)
	r.intent.Hash[0]++
	_, err = r.IssueRuleCommand(ruleContext(t), r.intent)
	require.ErrorIs(t, err, ErrConflict)
	r.intent.Hash[0]--
	r.intent.ID = uuid.New()
	_, err = r.IssueRuleCommand(ruleContext(t), r.intent)
	require.ErrorIs(t, err, ErrConflict)
	require.Len(t, r.sent, 1)
}

func TestRuleBlockedAttempts(t *testing.T) {
	for _, tc := range []struct {
		name       string
		setup      func(*ruleFixture)
		state      State
		generation int64
		reason     string
	}{
		{"permit expires before CAS", func(r *ruleFixture) {
			r.allowed = func() bool { r.clk.Advance(2 * time.Second); return true }
		}, Created, 0, ""},
		{"broadcast after CAS", func(r *ruleFixture) {
			r.allowed = func() bool { return r.checks < 2 }
		}, Created, 1, ""},
		{"superseded", func(r *ruleFixture) { r.store.superseded = true }, Failed, 0, ErrSuperseded.Reason()},
		{"session unavailable", func(r *ruleFixture) { r.sessionErr = ErrUnavailable }, Queued, 0, ""},
		{"temporary IAM error", func(r *ruleFixture) { r.authorityErr = ErrUnavailable }, Created, 0, ""},
		{"pre-send conflict", func(r *ruleFixture) {
			r.allowed = func() bool { r.store.changeErr = ErrConflict; return true }
		}, Created, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRuleFixture(t, Set)
			tc.setup(r)
			c := r.issue(t)
			require.Equal(t, tc.state, c.State)
			require.Equal(t, tc.generation, c.Rule.Generation)
			require.Equal(t, tc.reason, c.ErrorReason)
			require.False(t, c.DeliveryUnconfirmed())
			require.Empty(t, r.sent)
			if c.State == Queued {
				require.NotEmpty(t, r.store.intents)
				require.Equal(t, RuleReady, c.Rule.State)
			}
		})
	}
}

func TestRuleAbandonedSending(t *testing.T) {
	r := newRuleFixture(t, Set)
	r.pending = func(Command) Outcome {
		// 写出后进程未能提交结果，接管者只能观察到 SENDING。
		r.store.changeErr = ErrUnavailable
		return Outcome{Result: Written}
	}
	c := r.issue(t)
	require.True(t, c.DeliveryUnconfirmed())
	require.Equal(t, RuleSending, c.Rule.State)
	_, err := r.IssueRuleCommand(ruleContext(t), r.intent)
	require.ErrorIs(t, err, ErrConflict)
	r.store.changeErr = nil
	r.clk.Advance(lease + time.Second)
	ctx := ruleContext(t)
	require.NoError(t, r.ReviewRule(ctx, c.Ref))
	got := r.issue(t)
	require.Equal(t, RuleUnknown, got.Rule.State)
	require.Empty(t, got.Rule.ReviewAt)
	require.True(t, got.DeliveryUnconfirmed())
	require.NoError(t, r.Redispatch(ctx, c.Ref))
	require.Len(t, r.sent, 1)
	r.clk.Advance(2 * time.Hour)
	require.NoError(t, r.Expire(ctx, c.Ref, Async))
	expired := r.issue(t)
	require.True(t, expired.DeliveryUnconfirmed())
	r.clk.Advance(time.Second)
	require.NoError(t, r.Receive(ctx, Feedback{
		Device: c.device(), MessageID: c.ID.String(),
		Reply: &Reply{Code: 200, At: r.clk.Now()},
	}, nil))
	late := r.issue(t)
	require.Equal(t, Expired, late.State)
	require.False(t, late.DeliveryUnconfirmed())
	require.Equal(t, RuleWritten, late.Rule.State)
	require.Equal(t, expired.TerminalRevision, late.TerminalRevision)
	require.Equal(t, expired.FinishedAt, late.FinishedAt)
}

func (r *ruleFixture) Encode(_ context.Context, _ Product, c Command) ([]byte, Outcome) {
	if r.encoded != nil {
		return r.encoded, Outcome{}
	}
	return c.Payload, Outcome{}
}

func TestRuleRawKeyAndContent(t *testing.T) {
	r := newRuleFixture(t, Set, "raw")
	r.encoded = []byte{0x5a, 0xf1}
	c := r.issue(t)
	require.Empty(t, r.sent)
	require.Equal(t, ErrRuleUnsafe.Reason(), c.ErrorReason)
	original := Command{NumericID: 456, Payload: []byte(`{"id":"456","method":"thing.property.set","params":{"light":true}}`)}
	for _, tc := range []struct {
		raw   string
		valid bool
	}{
		{`{"id":456,"method":"thing.property.set","params":{"light":true}}`, true},
		{`{"id":"456","method":"thing.property.set","params":{"light":false}}`, false},
		{`{"id":"456","method":"thing.service.start","params":{"light":true}}`, false},
		{`{"id":"123","method":"thing.property.set","params":{"light":true}}`, false},
		{`{"id":"456","params":{}}`, false},
	} {
		require.Equal(t, tc.valid, original.preservesRaw([]byte(tc.raw)), tc.raw)
	}
}

func TestRuleRawDigestFrozen(t *testing.T) {
	r := newRuleFixture(t, Set, "raw")
	r.pending = func(c Command) Outcome {
		r.encoded = append([]byte(" "), c.Payload...)
		return Outcome{Result: Transient, RetryOnce: true}
	}
	c := r.issue(t)
	require.Len(t, r.sent, 1)
	require.Equal(t, 2, r.permits)
	require.Equal(t, Failed, c.State)
	require.Equal(t, ErrRuleUnsafe.Reason(), c.ErrorReason)
	require.Equal(t, sha256.Sum256(r.sent[0].Payload), c.Rule.PayloadDigest)
	require.False(t, c.DeliveryUnconfirmed())
	require.Equal(t, RuleReady, c.Rule.State)
}

func TestRuleSyncOutcome(t *testing.T) {
	for _, tc := range []struct {
		name  string
		deny  bool
		state State
	}{
		{"offline", true, Failed},
		{"early receipt", false, Succeeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRuleFixture(t, Invoke)
			ctx := ruleContext(t)
			if tc.deny {
				r.session = Session{}
			} else {
				r.pending = func(c Command) Outcome {
					err := r.Receive(ctx, Feedback{
						Device: c.device(), MessageID: c.MessageID(),
						Reply: &Reply{Code: 200, At: r.clk.Now()},
					}, func(context.Context, uuid.UUID) error { r.notify <- struct{}{}; return nil })
					if err != nil {
						t.Errorf("记录早到应答失败 %v", err)
					}
					return Outcome{Result: Written}
				}
			}
			c := r.issue(t)
			require.Equal(t, tc.state, c.State)
			r.Wait()
			got := r.issue(t)
			require.Equal(t, c.TerminalRevision, got.TerminalRevision)
			require.Equal(t, c.FinishedAt, got.FinishedAt)
			require.Equal(t, c.ID, got.ID)
			require.False(t, got.DeliveryUnconfirmed())
			if !tc.deny {
				require.Len(t, r.sent, 1)
				require.Equal(t, RuleWritten, got.Rule.State)
				require.NotEmpty(t, got.SentAt)
			}
		})
	}
}

func TestRuleUnprovenFailure(t *testing.T) {
	for _, result := range []Result{"", "unrecognized", Transient, SessionError, ScriptError} {
		t.Run(string(result), func(t *testing.T) {
			r := newRuleFixture(t, Custom)
			r.pending = func(Command) Outcome { return Outcome{Result: result} }
			c := r.issue(t)
			require.True(t, c.DeliveryUnconfirmed())
			require.Equal(t, RuleUnknown, c.Rule.State)
			require.Empty(t, r.store.intents)
			r.clk.Advance(time.Minute)
			require.NoError(t, r.Redispatch(ruleContext(t), c.Ref))
			require.Len(t, r.sent, 1)
		})
	}
}

// 切换读快照模拟并发创建跨过首次查重和短期缓存读取的边界。
type replayStore struct {
	Store
	miss       int
	failure    int
	reads      int
	requestErr error
}

func (s *replayStore) RuleCommand(ctx context.Context, tenant, action, request uuid.UUID) (Command, error) {
	s.reads++
	if s.reads == s.failure {
		return Command{}, ErrUnavailable
	}
	if s.reads <= s.miss {
		return Command{}, nil
	}
	return s.Store.RuleCommand(ctx, tenant, action, request)
}

func (s *replayStore) Request(ctx context.Context, tenant uuid.UUID, req Request) (SavedRequest, error) {
	if s.requestErr != nil {
		return SavedRequest{}, s.requestErr
	}
	return s.Store.Request(ctx, tenant, req)
}

func TestRuleReplayVisibility(t *testing.T) {
	r := newRuleFixture(t, Custom)
	ctx := ruleContext(t)
	initial := r.issue(t)
	for _, tc := range []struct {
		name           string
		miss, failure  int
		shortErr, want error
	}{
		{"action persisted after first lookup", 1, 0, nil, nil},
		{"only short cache", 2, 0, nil, ErrConflict},
		{"first lookup failed", 0, 1, nil, ErrUnavailable},
		{"second lookup failed", 1, 2, nil, ErrUnavailable},
		{"short cache failed", 1, 0, ErrUnavailable, ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r.Store = &replayStore{Store: &r.store, miss: tc.miss, failure: tc.failure, requestErr: tc.shortErr}
			got, err := r.IssueRuleCommand(ctx, r.intent)
			require.ErrorIs(t, err, tc.want)
			if err == nil {
				require.Equal(t, initial.ID, got.ID)
			}
			require.Len(t, r.sent, 1)
		})
	}
	r.Store = &replayStore{Store: &r.store, failure: 1}
	_, err := r.GetRuleCommand(ctx, r.intent.TenantID, r.intent.Action.ActionID)
	require.ErrorIs(t, err, ErrUnavailable)
	r.Store = &r.store
	got, err := r.ruleCreateError(ctx, &r.intent, ErrDuplicate)
	require.NoError(t, err)
	require.Equal(t, initial.ID, got.ID)
	_, err = r.ruleCreateError(ctx, &r.intent, ErrUnavailable)
	require.ErrorIs(t, err, ErrUnavailable)
	r.intent.Action.ActionID, r.intent.ID = idgen.New(), uuid.New()
	_, err = r.ruleCreateError(ctx, &r.intent, ErrDuplicate)
	require.ErrorIs(t, err, ErrConflict)
	require.Len(t, r.sent, 1)
}

func TestRuleRevalidateOfflineFormat(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*ruleFixture, *Command)
		want   Result
	}{
		{"enabled with same model", func(*ruleFixture, *Command) {}, ""},
		{"disabled", func(r *ruleFixture, _ *Command) { r.resolveErr = ErrRuleRevoked }, RuleDenied},
		{"product missing", func(r *ruleFixture, _ *Command) { r.productErr = ErrProductNotFound }, RuleDenied},
		{"model changed", func(r *ruleFixture, _ *Command) { r.product.ModelVersion++ }, RuleDenied},
		{"product key changed", func(r *ruleFixture, _ *Command) { r.product.ProductKey = "other" }, RuleDenied},
		{"topic no longer valid", func(r *ruleFixture, _ *Command) { r.product.Subscriptions = nil }, RuleDenied},
		{"wrong device name", func(_ *ruleFixture, c *Command) { c.DeviceName = "other" }, RuleDenied},
		{"topic not local", func(_ *ruleFixture, c *Command) { c.Topic = "/other" }, RuleDenied},
		{"missing authority", func(r *ruleFixture, _ *Command) { r.Rules = nil }, RuleDenied},
		{"broadcast while checking", func(r *ruleFixture, _ *Command) { r.allowed = func() bool { return false } }, Transient},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRuleFixture(t, Custom)
			r.session = Session{}
			c := r.issue(t)
			require.Equal(t, Queued, c.State)
			tc.change(r, &c)
			_, _, out := r.permission(ruleContext(t), c)
			require.Equal(t, tc.want, out.Result)
			require.Empty(t, r.sent)
		})
	}
}

func TestRuleNoRetryAfterWindow(t *testing.T) {
	r := newRuleFixture(t, Set, "dangerous")
	r.pending = func(Command) Outcome { return Outcome{Result: NotSubscribed} }
	c := r.issue(t)
	require.Equal(t, Queued, c.State)
	require.Equal(t, RuleReady, c.Rule.State)
	require.Len(t, r.sent, 1)
	require.Len(t, r.store.intents, 1)
	r.clk.Advance(dedup)
	ctx := ruleContext(t)
	_, err := r.Fire(ctx, r.store.intents[0])
	require.NoError(t, err)
	require.NoError(t, r.ReviewRule(ctx, c.Ref))
	got := r.issue(t)
	require.Equal(t, Expired, got.State)
	require.False(t, got.DeliveryUnconfirmed())
	require.Equal(t, c.Rule.Generation, got.Rule.Generation)
	require.Len(t, r.sent, 1)
}

func TestRuleOfflineAdmission(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		deny         error
		invalidateAt int
		state        State
	}{
		{"source denied", ErrRuleRevoked, 0, Failed},
		{"epoch regression", ErrEpochRegression, 0, Failed},
		{"iam unavailable", ErrUnavailable, 0, Created},
		{"before capacity", nil, 2, Created},
		{"after clean", nil, 3, Created},
		{"before eviction", nil, 4, Created},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRuleFixture(t, Custom)
			r.session = Session{}
			old := idgen.New()
			r.queue.entries = []uuid.UUID{old}
			r.store.evicted = old
			r.authorityErr = tc.deny
			if tc.invalidateAt > 0 {
				r.allowed = func() bool { return r.checks < tc.invalidateAt }
			}
			c := r.issue(t)
			require.Equal(t, tc.state, c.State)
			require.Equal(t, []uuid.UUID{old}, r.queue.entries)
			require.Equal(t, 1, r.permits)
			require.Zero(t, c.Attempts)
			require.Empty(t, r.sent)
			ctx := ruleContext(t)
			if tc.state == Failed {
				require.Equal(t, ErrRuleRevoked.Reason(), c.ErrorReason)
				require.Empty(t, c.Rule.ReviewAt)
				return
			}
			require.Equal(t, r.clk.Now().Add(5*time.Second), c.Rule.ReviewAt)
			r.authorityErr, r.allowed = nil, nil
			require.NoError(t, r.Redispatch(ctx, c.Ref))
			require.NoError(t, r.ReviewRule(ctx, c.Ref))
			require.Equal(t, 1, r.permits, "创建扫描不能重置退避")
			r.clk.Advance(5 * time.Second)
			require.NoError(t, r.ReviewRule(ctx, c.Ref))
			require.Equal(t, 2, r.permits)
			require.Equal(t, Queued, r.issue(t).State)
			require.Equal(t, []uuid.UUID{c.ID}, r.queue.entries)
			require.Empty(t, r.sent)
		})
	}
}
