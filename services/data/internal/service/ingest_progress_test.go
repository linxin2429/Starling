package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type proofFailures struct {
	results   []string
	paused    bool
	partition int
	err       error
}

func (m *proofFailures) Confirm(context.Context, []coverage.Completion) (int, bool, error) {
	return 0, false, m.err
}

func (m *proofFailures) Reject(_ context.Context, partition int) error {
	m.partition = partition
	return m.err
}

func (m *proofFailures) IngestBatch(_ context.Context, result string, _ int, _ time.Duration) {
	m.results = append(m.results, result)
}

func (m *proofFailures) RuleExec(_ context.Context, result string, _ time.Duration) {
	m.results = append(m.results, result)
}

func (m *proofFailures) CoverageGap(_ context.Context, source, cause string) {
	m.results = append(m.results, source+"/"+cause)
}

func (m *proofFailures) Mirror(_ context.Context, result string, _ time.Duration) {
	m.results = append(m.results, result)
}

func (m *proofFailures) UnprovenFailure(_ context.Context, kind string) {
	m.results = append(m.results, kind)
}

func (m *proofFailures) ExpiredPoints(context.Context, int) {
	m.results = append(m.results, "expired")
}

type discardedProof struct {
	proofFailures
	bounds, atConfirm map[uuid.UUID]time.Time
}

func (p *discardedProof) Select(context.Context, uuid.UUID, time.Time) (route.Database, error) {
	return route.Database{Name: "iot_d30", KeepDays: 30}, nil
}

func (p *discardedProof) Confirm(context.Context, []coverage.Completion) (int, bool, error) {
	p.atConfirm = p.bounds
	p.results = append(p.results, "confirmed")
	return 1, true, nil
}

func (p *discardedProof) Observe(context.Context, uuid.UUID, []coverage.Observation) error {
	return errors.New("不应更新状态")
}

func (p *discardedProof) RecordGap(context.Context, coverage.Incident) error {
	return errors.New("不应登记缺口")
}

func (p *discardedProof) RetainRaw(_ context.Context, _ uuid.UUID, bounds map[uuid.UUID]time.Time) error {
	p.bounds = bounds
	p.results = append(p.results, "retained")
	return p.err
}

func TestRetainBeforeConfirm(t *testing.T) {
	t.Parallel()
	now := time.Unix(1800000000, 0).UTC()
	at := now.Add(-28*24*time.Hour - 12*time.Hour)
	a, b := idgen.New(), idgen.New()
	event := func(tenant uuid.UUID, when time.Time) ingest.Message {
		return ingest.Message{
			Device: ingest.Device{TenantID: tenant, ProductID: idgen.New(), DeviceID: idgen.New()},
			Mid:    idgen.New(), Stable: schema.Events, Received: now, At: when,
		}
	}
	prop := event(b, at)
	prop.Stable = ""
	prop.Points = []ingest.Point{
		{ID: "x", Time: at.Add(-time.Second), Eligible: new(false)},
		{ID: "x", Time: at, Eligible: new(false)},
	}
	msgs := []ingest.Message{event(a, at.Add(time.Minute)), prop, event(a, at)}
	for _, fail := range []bool{false, true} {
		state := new(discardedProof)
		if fail {
			state.err = errors.New("下界未持久化")
		}
		p := Progress{
			Clock: clock.NewFake(now), Journal: state, Evidence: state, Metrics: state, Epoch: idgen.New(),
			Pause: func() { state.paused = true },
		}
		planner := ingest.Planner{Clock: p.Clock, Routes: state}
		rows, results := planner.Prepare(t.Context(), msgs)
		require.Empty(t, rows)
		p.persist(t.Context(), WriterTD, []*mq.Delivery{{}, {}, {}}, msgs, results, now)
		require.Equal(t, fail, state.paused)
		if fail {
			require.Equal(t, "retained", state.results[len(state.results)-1])
			for i := range results {
				require.Equal(t, ingest.Held, results[i].Outcome)
				require.ErrorIs(t, results[i].Err, state.err)
			}
			continue
		}
		require.Equal(t, map[uuid.UUID]time.Time{
			a: at.Add(time.Minute + time.Millisecond), b: at.Add(time.Millisecond),
		}, state.atConfirm)
	}
}

func TestRetentionFailureBeforeMirrorGap(t *testing.T) {
	t.Parallel()
	now := time.Unix(1800000000, 0).UTC()
	state := &discardedProof{proofFailures: proofFailures{err: errors.New("下界写入失败")}}
	p := Progress{
		Clock: clock.NewFake(now), Journal: state, Evidence: state, Metrics: state, Epoch: idgen.New(),
		Pause: func() { state.paused = true },
	}
	_, _, msg := qualifiedFixture(t)
	messages := []ingest.Message{{Device: ingest.Device{TenantID: msg.Tenant()}}, {}}
	d := &mq.Delivery{Message: *msg}
	results := []ingest.Result{{
		Outcome: ingest.Retry, Mirror: true, MirrorFailed: true, Discarded: 1, RawThrough: now.Add(-28 * 24 * time.Hour),
	}, {Outcome: ingest.Written}}
	p.persist(t.Context(), WriterTD, []*mq.Delivery{d, {}}, messages, results, now)
	require.True(t, state.paused)
	require.Equal(t, []string{"retained"}, state.results)
	for _, r := range results {
		require.Equal(t, ingest.Held, r.Outcome)
		require.ErrorIs(t, r.Err, state.err)
	}
	state.results = nil
	results[0] = ingest.Result{Outcome: ingest.Expired, Discarded: 1, RawThrough: now}
	p.persist(t.Context(), WriterTD, nil, messages, results, now)
	require.Empty(t, state.results, "批内已有暂停时不提交下界")
}

func TestIncompleteProgress(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	state := &proofFailures{err: errors.New("主库不可用")}
	now := time.Unix(10, 0)
	p := Progress{
		Journal: state, Metrics: state, Clock: clock.NewFake(now),
		Receipts: proof.ReceiptConfig{Partitions: 1},
		Pause:    func() { state.paused = true },
	}
	_, _, m := qualifiedFixture(t)
	d := &mq.Delivery{Message: *m}
	require.ErrorIs(t, p.Receipt(ctx, d), mq.ErrSkip)
	require.True(t, mq.IsPermanent(p.Receipt(ctx, &mq.Delivery{})))
	var message ingest.Message
	p.checkDelivery("other", d, &message)
	require.NoError(t, message.Invalid)
	p.checkDelivery(WriterTD, d, &message)
	require.ErrorIs(t, message.Invalid, errEnvelope)
	p.checkDelivery(WriterLatest, d, &message)
	result := []ingest.Result{{Outcome: ingest.Invalid, Mirror: true, MirrorFailed: true}}
	p.persist(ctx, WriterTD, []*mq.Delivery{d}, []ingest.Message{message}, result, now)
	require.True(t, state.paused)
	require.Equal(t, -1, state.partition)
	require.Equal(t, ingest.Held, result[0].Outcome)
	require.ErrorIs(t, result[0].Err, state.err)
	p.persist(ctx, WriterRuleExec, nil, []ingest.Message{{At: now}, {At: now}},
		[]ingest.Result{{Outcome: ingest.Held}, {Outcome: ingest.Skipped}}, now)
	p.recordMirror(ctx, ingest.Result{Outcome: ingest.Held, MirrorFailed: true}, time.Millisecond)
	require.Equal(t, []string{"rejected", "invalid", "ingest/missing", "retry", "gap", "retry"}, state.results)
}

func TestOperationProgress(t *testing.T) {
	t.Parallel()
	state := new(proofFailures)
	p := Progress{Metrics: state, Receipts: proof.ReceiptConfig{Partitions: 8}}
	ctx := t.Context()
	for _, tc := range []struct{ typ, token, kind string }{
		{mq.CETypeLogReported, "log", "log"},
		{mq.CETypeRequestReceived, "req.job", "req"},
		{mq.CETypeOTAModuleRecorded, "ota", "ota"},
		{mq.CETypeJobExecutionRecorded, "job", "job"},
	} {
		_, _, m := operationSample(t, tc.typ, tc.token, "processor")
		a, ok := mq.ParseEventSubject(m.Subject)
		require.True(t, ok)
		stream := mq.PartitionStreamName(mq.StreamEvents, a.Partition)
		kind := p.archiveKind(m, stream, 5)
		require.Equal(t, tc.kind, kind)
		// 最后一次投递可能根本不返回结果。第一次重试就要能登记位置。
		bad := &ingest.Message{Invalid: errEnvelope}
		for _, outcome := range []ingest.Outcome{ingest.Retry, ingest.Invalid, ingest.Expired, ingest.Written} {
			require.True(t, p.canAdvance(ctx, kind, bad, ingest.Result{Outcome: outcome}))
		}
		require.False(t, p.canAdvance(ctx, kind, bad, ingest.Result{Outcome: ingest.Held}))
		require.Empty(t, p.archiveKind(m, stream, 0))
		require.Empty(t, p.archiveKind(m, "EVENTS_9", 5))
		original := m.Subject
		for _, token := range []string{"prop", "unknown"} {
			m.Subject = strings.Replace(original, "."+tc.token+".", "."+token+".", 1)
			require.Empty(t, p.archiveKind(m, stream, 5))
		}
		m.Subject = original
		m.Header.Set(mq.HeaderType, mq.CETypePropertyReported)
		require.Empty(t, p.archiveKind(m, stream, 5))
		m.Header.Set(mq.HeaderType, tc.typ)
		m.Header[strings.ToUpper(mq.HeaderType)] = []string{tc.typ}
		require.Empty(t, p.archiveKind(m, stream, 5))
	}
	require.Equal(t, []string{"log", "req", "ota", "job"}, state.results)
	results := []ingest.Result{{Outcome: ingest.Invalid}, {Outcome: ingest.Held, Err: context.Canceled}}
	p.persist(ctx, WriterTD, nil, nil, results, time.Time{})
	for _, r := range results {
		require.Equal(t, ingest.Held, r.Outcome)
		require.ErrorIs(t, r.Err, context.Canceled)
	}
	m := ingest.Message{Points: make([]ingest.Point, 2)}
	require.True(t, confirmed(&m, ingest.Result{Outcome: ingest.Expired, Discarded: 2}))
	late := ingest.Result{Outcome: ingest.Expired, Discarded: 1}
	require.False(t, confirmed(&m, late))
	require.Equal(t, "retention", gapCause(&m, late))
}
