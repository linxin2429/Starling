package mq

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestPipelineStreams(t *testing.T) {
	t.Parallel()
	js := newEnv(t).conn.js
	ctx := t.Context()
	options := StreamOptions{MaxBytes: 1 << 20, MaxAge: time.Minute}
	plan := ProcPlanStream(tenantA, 1, options)
	guard := ProcGuardStream(tenantA, options)
	require.NoError(t, EnsureStreams(ctx, js, plan, guard))
	require.NoError(t, VerifyStreams(ctx, js, plan, guard))
	require.NoError(t, EnsureStreams(ctx, js, plan, guard))
	assert.Equal(t, []string{"ingest.plan." + tenantHex + ".1.block.>"}, plan.Subjects)
	assert.Zero(t, plan.MaxAge)
	assert.Zero(t, guard.MaxAge)
	require.Equal(t, int32(2048), guard.MaxMsgSize)
	_, err := js.Publish(ctx, "ingest.control."+tenantHex+".1.verify.63", make([]byte, ProcGuardMaxMsgSize+1))
	require.Error(t, err)
	require.ErrorIs(t, CheckStreamUpdate(ctx, js, ProcGuardStream(idgen.New(), options)), ErrStreamMismatch)
	require.ErrorIs(t, CheckStreamUpdate(ctx, js, ProcPlanStream(idgen.New(), 1, options)), ErrStreamMismatch)
	for _, mutate := range []func(*jetstream.StreamConfig){
		func(c *jetstream.StreamConfig) { c.MaxMsgSize = -1 },
		func(c *jetstream.StreamConfig) { c.AllowMsgTTL = true },
		func(c *jetstream.StreamConfig) { c.AllowDirect = true },
		func(c *jetstream.StreamConfig) { c.DiscardNewPerSubject = true },
		func(c *jetstream.StreamConfig) { c.MaxMsgsPerSubject = 2 },
		func(c *jetstream.StreamConfig) { c.DenyPurge = false },
		func(c *jetstream.StreamConfig) { c.DenyDelete = false },
		func(c *jetstream.StreamConfig) { c.AllowRollup = true },
		func(c *jetstream.StreamConfig) { c.MaxMsgs = 5 },
	} {
		got := guard
		mutate(&got)
		assert.NotEmpty(t, streamDiff(&guard, &got))
	}
	assert.True(t, sameSubjects([]string{"b", "a"}, []string{"a", "b"}))
	assert.False(t, wouldDropSubjects([]string{"b", "a"}, []string{"a", "b", "c"}))
	assert.True(t, wouldDropSubjects([]string{"b", "a"}, []string{"a", "c"}))
	assert.Equal(t, "ingest.receipt.15", IngestReceiptSubject(15))
	assert.Equal(t, StreamIngestReceipts, streamFamily(IngestScriptReceiptSubject))
	assert.Equal(t, StreamIngestReceipts, streamFamily(IngestReceiptSubject(0)))
	assert.Equal(t, "rule.exec."+tenantHex, RuleExecSubject(tenantA))
	assert.Equal(t, StreamRuleExec, streamFamily(RuleExecSubject(tenantA)))
}

func TestSinkGroupAndSubjectBoundaries(t *testing.T) {
	t.Parallel()
	for _, group := range []string{"default", "a", "canary-1", strings.Repeat("a", 31)} {
		assert.True(t, ValidSinkGroup(group), group)
	}
	for _, group := range []string{"", "app", "confirmed", "1", "1a", "x_1", "A", "a-", "a.b", strings.Repeat("a", 32)} {
		assert.False(t, ValidSinkGroup(group), group)
	}
	ctx := t.Context()
	js := newEnv(t).conn.js
	for _, tenants := range [][]uuid.UUID{nil, {uuid.Nil}, {tenantA, tenantA}} {
		require.ErrorIs(t, EnsureStreams(ctx, js, SinkStream("default", tenants, 0, StreamOptions{})), ErrStreamMismatch)
	}
	cfg := SinkStream("default", []uuid.UUID{tenantA}, 2, StreamOptions{MaxBytes: 4096})
	wildcard := cfg
	wildcard.Subjects = []string{"sink.>"}
	require.ErrorIs(t, EnsureStreams(ctx, js, wildcard), ErrStreamMismatch)
	exerciseSinkBoundaries(t, js, cfg)
	next := SinkStream("default", []uuid.UUID{tenantA, productA}, 2, StreamOptions{MaxBytes: 4096})
	require.NoError(t, EnsureStreams(ctx, js, next))
	require.ErrorIs(t, CheckStreamUpdate(ctx, js, cfg), ErrStreamMismatch)
	next.MaxMsgsPerSubject = 1
	require.ErrorIs(t, CheckStreamUpdate(ctx, js, next), ErrStreamMismatch)
}

func exerciseSinkBoundaries(t *testing.T, js jetstream.JetStream, cfg jetstream.StreamConfig) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, EnsureStreams(ctx, js, cfg))
	require.NoError(t, VerifyStreams(ctx, js, cfg))
	a, b := SinkSubject(tenantA, idgen.New()), SinkSubject(tenantA, idgen.New())
	first, err := js.Publish(ctx, a, make([]byte, 128), jetstream.WithMsgID("m1"))
	require.NoError(t, err)
	dupe, err := js.Publish(ctx, b, make([]byte, 128), jetstream.WithMsgID("m1"))
	require.NoError(t, err)
	assert.True(t, dupe.Duplicate)
	assert.Equal(t, first.Sequence, dupe.Sequence)
	_, err = js.Publish(ctx, a, make([]byte, 128), jetstream.WithMsgID("m2"))
	require.NoError(t, err)
	_, err = js.Publish(ctx, a, make([]byte, 128), jetstream.WithMsgID("m3"))
	require.Error(t, err)
	require.True(t, IsSubjectFull(fmt.Errorf("publish: %w", err)), err)
	_, err = js.Publish(ctx, b, make([]byte, 128), jetstream.WithMsgID("m4"))
	require.NoError(t, err)
	_, err = js.Publish(ctx, b, make([]byte, 4096), jetstream.WithMsgID("m5"))
	require.Error(t, err)
	require.False(t, IsSubjectFull(err))
	for _, other := range []error{
		nil, errors.New("maximum messages per subject exceeded"),
		&jetstream.APIError{Code: 503, ErrorCode: 10077, Description: "maximum bytes exceeded"},
		&jetstream.APIError{Code: 400, ErrorCode: 10077, Description: "maximum messages per subject exceeded"},
	} {
		assert.False(t, IsSubjectFull(other))
	}
}

func TestReplayMessage(t *testing.T) {
	t.Parallel()
	original, err := NewBuilder("rule", nil, nil).Build(t.Context(), &Event{
		Subject: RuleExecSubject(tenantA), Tenant: tenantA, Type: CETypeRuleExecutionRecorded, Data: []byte{4, 2},
	})
	require.NoError(t, err)
	a, err := ReplayMessage(original, 3)
	require.NoError(t, err)
	b, err := ReplayMessage(original, 3)
	require.NoError(t, err)
	assert.Equal(t, a, b)
	assert.Equal(t, original.Subject, a.Subject)
	assert.Equal(t, original.Data, a.Data)
	assert.Equal(t, original.Header.Get(HeaderID)+"-r3", a.Header.Get(HeaderMsgID))
	assert.Equal(t, 3, messageFrom(a).Replay())
	for k, v := range original.Header {
		if k != HeaderMsgID {
			assert.Equal(t, v, a.Header[k])
		}
	}
	_, err = ReplayMessage(a, 4)
	require.ErrorIs(t, err, ErrInvalidEvent)
	a.Data[0] = 0
	a.Header[HeaderID][0] = "corrupt"
	assert.Equal(t, b.Data, original.Data)
	assert.Equal(t, b.Header.Get(HeaderID), original.Header.Get(HeaderID))
	for _, n := range []int64{0, -1} {
		_, err = ReplayMessage(original, n)
		require.ErrorIs(t, err, ErrInvalidEvent)
	}
	for _, alter := range []func(*nats.Msg){
		func(m *nats.Msg) { m.Header.Set(HeaderID, "bad") },
		func(m *nats.Msg) { m.Header.Add(HeaderMsgID, "extra") },
		func(m *nats.Msg) { m.Header.Set("Ce-Id", "another") },
		func(m *nats.Msg) { m.Header.Del(HeaderTime) },
		func(m *nats.Msg) { m.Subject = ">" },
		func(m *nats.Msg) { m.Reply = "inbox" },
	} {
		m := nats.NewMsg(original.Subject)
		m.Data = original.Data
		for k, v := range original.Header {
			m.Header.Set(k, v[0])
		}
		alter(m)
		_, err = ReplayMessage(m, 1)
		require.ErrorIs(t, err, ErrInvalidEvent)
	}
}

func TestRejectUnexpectedDeliveryConfig(t *testing.T) {
	t.Parallel()
	opts := StreamOptions{}
	for _, stream := range []jetstream.StreamConfig{
		EventsStream(1, opts), IngestReceiptsStream(opts), RuleExecStream(opts),
		NotifyStream(opts), SubStream(opts), SinkStream("group", []uuid.UUID{tenantA}, 0, opts),
	} {
		t.Run(stream.Name, func(t *testing.T) {
			for _, mutate := range []func(*jetstream.StreamConfig){
				func(c *jetstream.StreamConfig) { c.NoAck = true },
				func(c *jetstream.StreamConfig) { c.MaxMsgSize = 4096 },
				func(c *jetstream.StreamConfig) { c.MaxMsgs = 1 },
				func(c *jetstream.StreamConfig) { c.SubjectTransform = &jetstream.SubjectTransformConfig{} },
				func(c *jetstream.StreamConfig) { c.RePublish = &jetstream.RePublish{} },
				func(c *jetstream.StreamConfig) { c.Sources = []*jetstream.StreamSource{{Name: StreamTimers}} },
				func(c *jetstream.StreamConfig) { c.Mirror = &jetstream.StreamSource{Name: StreamTimers} },
			} {
				got := stream
				mutate(&got)
				assert.NotEmpty(t, streamDiff(&stream, &got))
			}
		})
	}
}
