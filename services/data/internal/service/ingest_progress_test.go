package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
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
