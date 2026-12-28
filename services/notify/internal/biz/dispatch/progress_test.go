package dispatch

import (
	"bytes"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/rollout"
)

func progress(c Channel) *Progress {
	j := testJob(c)
	return &Progress{RetryLimits: RetryLimits{AutoLimit: 4, ManualLimit: 2}, Update: Update{Ref: j.Ref}, SendCount: 1, CanQuery: c.DeliveryCapable(j.Endpoint)}
}

func TestFrozenMemberRejections(t *testing.T) {
	t.Parallel()
	now := testInstant()
	id, other := uuid.NewV4().String(), uuid.NewV4().String()
	for _, tc := range []struct {
		why, state string
	}{
		{"SOURCE_REVOKED", "SUPPRESSED"},
		{"RECIPIENT_REVOKED", "SUPPRESSED"},
		{"EXPIRED", "FAILED"},
	} {
		p := progress(SMTP)
		permit := Permit{Rejections: map[string]string{id: tc.why}}
		require.NoError(t, p.RejectMembers(Send, now, permit))
		require.Equal(t, tc.state, p.State)
		require.Equal(t, tc.why, p.Reason)
		require.False(t, p.CanRetry(now))
		require.Equal(t, permit.Rejections, p.Rejections)
		delete(permit.Rejections, id)
		require.Equal(t, tc.why, p.Rejections[id])
	}
	p := progress(SMTP)
	p.MemberCount = 2
	before := p.Update
	for _, bad := range []Permit{
		{},
		{Rejections: map[string]string{id: "SOURCE_REVOKED"}},
		{Rejections: map[string]string{id: "SOURCE_REVOKED", "": "GROUP_INVALIDATED"}},
		{Rejections: map[string]string{id: "SOURCE_REVOKED", other: ""}},
		{Rejections: map[string]string{id: "SOURCE_REVOKED", other: "未审查的上游原因"}},
		{Rejections: map[string]string{id: "GROUP_INVALIDATED", other: "GROUP_INVALIDATED"}},
	} {
		require.Error(t, p.RejectMembers(Send, now, bad))
		require.True(t, p.Equal(before))
	}
	good := Permit{Rejections: map[string]string{id: "SOURCE_REVOKED", other: "GROUP_INVALIDATED"}}
	require.Error(t, p.RejectMembers(Query, now, good))
	good.Allowed = true
	require.Error(t, p.RejectMembers(Send, now, good))
	good.Allowed = false
	require.NoError(t, p.RejectMembers(Send, now, good))
	require.Equal(t, "GROUP_INVALIDATED", p.Reason)
	require.False(t, p.Equal(before))
	for _, value := range []any{good, p.Update} {
		raw, err := Encode(value)
		require.NoError(t, err)
		require.False(t, bytes.Contains(raw, []byte(id)))
		require.False(t, bytes.Contains(raw, []byte(other)))
	}
	before = p.Update
	before.Rejections = nil
	require.False(t, p.Equal(before))
	before = p.Update
	before.Disputed = true
	require.False(t, p.Equal(before))
}

func TestDisputedFailureCannotRetry(t *testing.T) {
	t.Parallel()
	p := progress(SMTP)
	p.State, p.Retryable = "FAILED", true
	now := testInstant()
	require.True(t, p.CanRetry(now))
	p.Disputed = true
	require.False(t, p.CanRetry(now))
	require.Empty(t, p.Retry(now))
	require.Zero(t, p.ManualCount)
}

func TestFollowOriginalSend(t *testing.T) {
	t.Parallel()
	start := testInstant()
	for _, tc := range []struct {
		kind  Channel
		first time.Duration
	}{
		{AliSMS, 30 * time.Second}, {TencentSMS, 30 * time.Second}, {AliVoice, 5 * time.Minute}, {Webhook, 5 * time.Second},
	} {
		p := progress(tc.kind)
		o := Observation{Result: Accepted, StartedAt: start, ObservedAt: start.Add(time.Second)}
		step := p.Settle(Send, o, o.ObservedAt, 0, false)
		require.Equal(t, Query, step.Operation)
		require.Equal(t, start.Add(tc.first), step.Due)
		require.True(t, p.ReceiptPending)
		require.Equal(t, start.Add(ObservationAge), step.Deadline)
		var count int
		for !step.LocalOnly {
			require.Less(t, count, 10)
			count++
			step = p.Settle(Query, Observation{Result: Pending}, step.Due, 10, false)
			require.Equal(t, Query, step.Operation)
			require.Equal(t, start.Add(ObservationAge), step.Deadline)
			if step.Due.After(start.Add(24 * time.Hour)) {
				require.Equal(t, "RECEIPT_TIMEOUT", p.Reason)
				require.Equal(t, "UNKNOWN", p.State)
			}
		}
		require.Equal(t, start.Add(ObservationAge), step.Due)
		require.Empty(t, p.Follow(step.Due, 0))
		require.False(t, p.ReceiptPending)
		require.Equal(t, o.ObservedAt, p.AcceptedAt)
	}
	require.Equal(t, time.Second, Backoff(-1))
	require.Equal(t, 60*time.Second, Backoff(10))
}

func TestStagesAndRevocation(t *testing.T) {
	t.Parallel()
	now := testInstant()
	send := Observation{Result: Accepted, StartedAt: now, ObservedAt: now}
	p := progress(SMTP)
	require.Empty(t, p.Settle(Send, send, now, 0, false))
	require.False(t, p.ReceiptPending)
	require.Equal(t, "ACCEPTED", p.State)
	p = progress(Webhook)
	send.Result = Delivered
	require.Empty(t, p.Settle(Send, send, now, 0, false))
	require.Equal(t, now, p.DeliveredAt)
	p = progress(AliSMS)
	send.Result = Accepted
	p.Settle(Send, send, now, 0, false)
	stop := p.Stop(Query, now, "DENIED", true)
	require.True(t, stop.LocalOnly)
	require.Equal(t, "ACCEPTED", p.State)
	require.Equal(t, now.Add(24*time.Hour), stop.Due)
	p = progress(AliSMS)
	require.Empty(t, p.Stop(Send, now, "DENIED", true))
	require.Equal(t, "SUPPRESSED", p.State)
	require.Empty(t, p.Settle(Probe, Observation{Result: Connected}, now, 0, false))
	require.Equal(t, "CONNECTED", p.State)
	p = progress(AliSMS)
	require.Empty(t, p.Settle(Probe, Observation{Result: NotSent}, now, 0, false))
	require.Equal(t, "FAILED", p.State)
	for _, r := range []Result{Failed, Delivered} {
		p = progress(AliSMS)
		send.Result = Unknown
		p.Settle(Send, send, now, 0, false)
		out := Observation{Result: r, ObservedAt: now.Add(time.Hour)}
		require.Empty(t, p.Settle(Query, out, out.ObservedAt, 0, false))
		require.Equal(t, string(r), p.State)
		require.False(t, p.ReceiptPending)
		require.False(t, p.Retryable)
		require.Equal(t, out.ObservedAt, p.AcceptedAt)
	}
}

func TestOnlyKnownUnacceptedRetries(t *testing.T) {
	t.Parallel()
	now := testInstant()
	for _, tc := range []struct {
		r      Result
		reason string
		retry  bool
	}{
		{NotSent, "TRANSPORT", true},
		{NotSent, "EXPIRED", true},
		{Rejected, "TEMPORARY", true},
		{Rejected, "RATE_LIMIT", true},
		{Rejected, "REQUEST", false},
		{NotSent, "IDENTITY", false},
		{Unknown, "TRANSPORT", false},
		{Unknown, "PROTOCOL", false},
		{Accepted, "", false},
	} {
		p := progress(SMTP)
		o := Observation{Result: tc.r, StartedAt: now, ObservedAt: now, Evidence: Evidence{Reason: tc.reason}}
		step := p.Settle(Send, o, now, 20, false)
		require.Equal(t, tc.retry, step.Operation == Send)
		if tc.retry {
			require.Equal(t, now.Add(6*time.Second), step.Due)
			require.True(t, p.Settle(Send, o, now, 0, true).Due.IsZero())
		}
		require.False(t, p.CanRetry(now))
	}
	p := progress(SMTP)
	o := Observation{Result: Rejected, StartedAt: now, Evidence: Evidence{Reason: "RATE_LIMIT", RetryAfterSeconds: 180}}
	require.Equal(t, now.Add(3*time.Minute), p.Settle(Send, o, now, 0, false).Due)
	p.ExpiresAt = now.Add(10 * time.Second)
	require.Empty(t, p.Settle(Send, o, now, 0, false))
	require.False(t, p.Retryable)
	p = progress(SMTP)
	p.SendCount = 4
	require.True(t, p.Settle(Send, o, now, 0, false).LocalOnly)
	require.True(t, p.CanRetry(now))
	require.Equal(t, Send, p.Retry(now).Operation)
	require.Empty(t, p.Retry(now))
	p.SendCount = 5
	p.MemberCount = 2
	require.Empty(t, p.Settle(Send, o, now, 0, false))
	require.False(t, p.CanRetry(now))
}

func TestCircuitBoundaries(t *testing.T) {
	t.Parallel()
	var c Circuit
	start := testInstant()
	require.True(t, c.Admit(start, "a").IsZero())
	c.Complete("a", start, "EXPIRED", 0)
	require.Empty(t, c.Hits)
	for i := range 20 {
		reason := ""
		if i%2 == 0 {
			reason = "SERVICE"
		}
		c.Complete("a", start, reason, 0)
	}
	require.Equal(t, start.Add(30*time.Second), c.OpenUntil)
	require.Equal(t, c.OpenUntil, c.Admit(start, "b"))
	now := c.OpenUntil
	require.True(t, c.Admit(now, "b").IsZero())
	require.False(t, c.Admit(now, "c").IsZero())
	c.Complete("other", now, "", 0)
	require.Equal(t, "b", c.Holder)
	c.Complete("b", now, "TRANSPORT", 0)
	require.Equal(t, now.Add(time.Minute), c.OpenUntil)
	now = c.OpenUntil
	require.True(t, c.Admit(now, "d").IsZero())
	c.Complete("d", now, "", 0)
	require.Empty(t, c)
	for range 5 {
		c.Complete("a", now, "TRANSPORT", 0)
	}
	require.Equal(t, now.Add(30*time.Second), c.OpenUntil)
	c.Complete("a", now, "RATE_LIMIT", 60)
	require.Equal(t, now.Add(time.Minute), c.OpenUntil)
	c.Complete("a", now, "IDENTITY", 0)
	require.True(t, c.Blocked)
}

func TestBudgetDimensions(t *testing.T) {
	t.Parallel()
	s := Subjects{Tenant: []byte{1}, Channel: []byte{2}, Account: []byte{3}, Target: []byte{4}}
	for _, c := range Channels() {
		dims := s.Limits(Send, c, 3, 2)
		require.GreaterOrEqual(t, len(dims), 3)
		require.Equal(t, 2, dims[1].Limit)
		require.Equal(t, s.Target, dims[2].Subject)
	}
	require.Empty(t, s.Limits(Probe, SMTP, 0, 1))
	require.Equal(t, "query", s.Limits(Query, AliSMS, 0, 0)[0].Name)
	now := testInstant()
	var b Bucket
	daily := s.Limits(Send, AliSMS, 600, 0)[3]
	require.True(t, b.Reserve(daily, now).IsZero())
	require.Equal(t, now.Truncate(24*time.Hour).Add(24*time.Hour), b.Reserve(daily, now))
	dim := s.TestLimit()
	for range 10 {
		require.True(t, b.Reserve(dim, now).IsZero())
	}
	require.Equal(t, now.Add(time.Hour), b.Reserve(dim, now))
	require.True(t, b.Reserve(dim, now.Add(time.Hour)).IsZero())
}

func TestEvidenceStages(t *testing.T) {
	t.Parallel()
	now := testInstant()
	m := testMaterial(testJob(AliSMS), Send)
	c := Claim{
		Lease:     Lease{TenantID: m.TenantID, JobID: m.DispatchID, Generation: 1, ExpireTime: m.Deadline},
		ProofHash: make([]byte, 32), RequestID: uuid.NewV4().String(),
	}
	require.NoError(t, c.Check())
	c.RequestID = m.DispatchID
	require.Error(t, c.Check())
	r := Report{
		Operation: Send, Token: Token{TenantID: m.TenantID, AttemptID: m.AttemptID, Proof: make([]byte, 32)},
		RequestID: uuid.NewV4().String(), Observation: Observation{
			StartedAt: now, ObservedAt: now, Result: Accepted, Evidence: Evidence{TargetKey: m.TargetKey},
		},
	}
	require.NoError(t, r.Check())
	for _, tc := range []struct {
		c         Channel
		kind, ref string
	}{
		{SMTP, "RELAY_ACCEPTED", ""},
		{DingTalk, "BOT_ACCEPTED", ""},
		{Webhook, "HTTP_ACCEPTED", ""},
		{AliSMS, "SMS_ACCEPTED", "id"},
		{TencentSMS, "SMS_ACCEPTED", "id"},
		{AliVoice, "VOICE_ACCEPTED", "id"},
	} {
		r.Evidence.Kind, r.Evidence.ProviderRef = tc.kind, tc.ref
		require.True(t, r.Binds(tc.c, QueryKey{}))
		r.Evidence.Kind = "MISMATCH"
		require.False(t, r.Binds(tc.c, QueryKey{}))
	}
	r.Operation = Query
	require.Error(t, r.Check())
	r.Result = Delivered
	r.Evidence.Kind = "VOICE_PLAYED"
	require.NoError(t, r.Check())
	require.True(t, r.Binds(AliVoice, QueryKey{ProviderRef: "id"}))
	require.False(t, r.Binds(AliVoice, QueryKey{}))
	r.Evidence.ReceiptBody = []byte("unexpected")
	require.False(t, r.Binds(AliVoice, QueryKey{ProviderRef: "id"}))
	r.Result = Pending
	r.Evidence = Evidence{Reason: "WAITING", TargetKey: m.TargetKey}
	require.NoError(t, r.Check())
	require.True(t, r.Binds(AliSMS, QueryKey{}))
	r.Operation, r.Result, r.StartedAt = Probe, Connected, time.Time{}
	r.Evidence.Kind, r.Evidence.Reason = "TLS", ""
	require.NoError(t, r.Check())
	require.True(t, r.Binds(Webhook, QueryKey{}))
	r.Evidence.Reason = "wild reason"
	require.Error(t, r.Check())
	r.Evidence.Reason = ""
	r.Evidence.ProviderRef = "\x00"
	require.Error(t, r.Check())
	r.Evidence.TargetKey = nil
	require.Error(t, r.Check())
	r.Proof = nil
	require.Error(t, r.Check())
}

func TestBoundedRetry(t *testing.T) {
	t.Parallel()
	for _, r := range []RetryLimits{{}, {AutoLimit: 5}, {AutoLimit: 2, ManualLimit: 3}, {AutoLimit: -1}} {
		require.False(t, r.Valid())
	}
	now := testInstant()
	p := progress(SMTP)
	p.RetryLimits = RetryLimits{AutoLimit: 1}
	require.True(t, p.Valid())
	p.ObserveFrom = now.Add(-time.Minute)
	p.ReconcileUntil = now.Add(ObservationAge)
	step := p.Settle(Send, Observation{Result: NotSent, Evidence: Evidence{Reason: "TRANSPORT"}}, now, 0, false)
	require.Zero(t, step)
	require.False(t, p.Retryable)
	require.Zero(t, p.ObserveFrom)
	require.Zero(t, p.ReconcileUntil)
}

func TestMultiRequestBudget(t *testing.T) {
	t.Parallel()
	var b Bucket
	now := testInstant()
	dim := Subjects{}.Limits(Query, TencentSMS, 2, 0)[0]
	require.Zero(t, b.Reserve(dim, now))
	dim.Units = 3
	require.Zero(t, b.Reserve(dim, now.Add(time.Millisecond)))
	require.Equal(t, now.Add(time.Second+time.Millisecond), b.Reserve(dim, now.Add(5*time.Millisecond)))
	require.Len(t, b.Hits, 5)
	dim.Units = 6
	require.False(t, b.Reserve(dim, now.Add(2*time.Second)).IsZero())
	dim.Units = 5
	require.Zero(t, b.Reserve(dim, now.Add(2*time.Second)))
}

func TestConflictingEvidence(t *testing.T) {
	t.Parallel()
	now := testInstant()
	r := Report{Operation: Send, Observation: Observation{
		Result: Accepted, StartedAt: now, ObservedAt: now,
		Evidence: Evidence{Kind: "SMS_ACCEPTED", ProviderRef: "ref", Reason: "TEMPORARY"},
	}}
	require.False(t, r.Binds(AliSMS, QueryKey{}))
	r.Evidence.Reason = ""
	r.Evidence.RetryAfterSeconds = 1
	require.False(t, r.Binds(AliSMS, QueryKey{}))
	r.Evidence.RetryAfterSeconds = 0
	r.Evidence.ProviderTime = now
	require.False(t, r.Binds(AliSMS, QueryKey{}))
	r.Operation = Query
	r.Result = Delivered
	r.Evidence.Kind = "SMS_REPORT"
	require.True(t, r.Binds(AliSMS, QueryKey{ProviderRef: "ref"}))
	r.Evidence.ProviderTime = now.Add(7 * time.Minute)
	require.False(t, r.Binds(AliSMS, QueryKey{ProviderRef: "ref"}))
	r.Operation = Send
	r.StartedAt = time.Time{}
	r.Result = Rejected
	r.Evidence = Evidence{Reason: "TEMPORARY"}
	require.False(t, r.Binds(AliSMS, QueryKey{}))
	require.True(t, r.Binds(SMTP, QueryKey{}))
	r.Result = NotSent
	require.False(t, r.Binds(SMTP, QueryKey{}))
	r.Evidence.Reason = "EXPIRED"
	require.True(t, r.Binds(SMTP, QueryKey{}))
	r.Result = Unknown
	require.True(t, r.Binds(AliSMS, QueryKey{}))
	r.Result = ""
	require.False(t, r.Binds(AliSMS, QueryKey{}))
}

func TestRollout(t *testing.T) {
	t.Parallel()
	tenant := uuid.NewV4().String()
	g, err := rollout.Config{Internal: tenant, External: tenant}.Compile("prod")
	require.NoError(t, err)
	for _, op := range []Operation{Send, Probe, Query} {
		require.True(t, op.AllowedBy(g, tenant))
		require.False(t, op.AllowedBy(g, "unknown"))
		require.False(t, op.AllowedBy(g, uuid.Nil().String()))
		require.Equal(t, op == Query, op.AllowedBy(g, uuid.NewV4().String()))
		require.Equal(t, op == Query, op.AllowedBy(rollout.Gate{}, tenant))
	}
	require.False(t, Operation("invalid").AllowedBy(g, tenant))
}
