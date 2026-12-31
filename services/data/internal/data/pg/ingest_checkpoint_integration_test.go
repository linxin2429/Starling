//go:build integration

package pg_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

type streamSample struct {
	data  coverage.Sample
	calls int
}

func (s *streamSample) Sample(context.Context, bool) (coverage.Sample, error) {
	s.calls++
	return s.data, nil
}

func newStreamSample(j *pg.Journal, b *proof.Baseline) *streamSample {
	s := &streamSample{data: coverage.Sample{At: j.Clock.Now(), Uplink: []int64{2, 1}, Retry: 1, Events: []int64{1, 0}}}
	s.data.Digest[0], s.data.Leadership[0] = 7, 8
	add := func(pos proof.Position, tail int64) {
		s.data.Tracks = append(s.data.Tracks, coverage.Track{
			Stream: pos.Name, CreatedAt: pos.CreatedAt,
			Digest: s.data.Digest, Consumers: []byte("[]"), Tail: tail,
		})
	}
	for p := range b.Uplink {
		add(b.Uplink[p], s.data.Uplink[p])
		add(b.Events[p], s.data.Events[p])
	}
	add(b.ScriptRetry, s.data.Retry)
	return s
}

func testRound(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, b := newJournal(t, d)
	j.Clock = clock.Real()
	s := newStreamSample(j, b)
	r, err := j.Round(ctx, s)
	require.NoError(t, err)
	require.Positive(t, r.Lease)
	require.True(t, r.Latest.IsZero())
	require.Equal(t, 1, s.calls)
	require.EqualValues(t, 3, r.UplinkMissing)
	other := *j
	other.Owner = idgen.New()
	standby, err := other.Round(ctx, s)
	require.NoError(t, err)
	require.Zero(t, standby.Lease)
	require.True(t, standby.First.Equal(r.First))
	require.Zero(t, standby.UplinkMissing)
	require.Equal(t, 1, s.calls)
	ack := func(stream string, seq []int64, retry int64, events ...int64) {
		t.Helper()
		_, _, err := j.Confirm(ctx, []coverage.Completion{{
			Stream: stream, Sequences: seq,
			MaxRetrySeq: retry, MaxEventSeq: events,
		}})
		require.NoError(t, err)
	}
	ack(b.Uplink[0].Name, []int64{2}, 2, 2, 1)
	ack(b.Uplink[1].Name, []int64{1}, 0, 1, 0)
	r, err = j.Round(ctx, s)
	require.NoError(t, err)
	require.EqualValues(t, 1, r.UplinkMissing)
	ack(b.Uplink[0].Name, []int64{1}, 0, 1, 0)
	r, err = j.Round(ctx, s)
	require.NoError(t, err)
	require.EqualValues(t, 2, r.RetryMissing)
	require.Zero(t, r.EventsMissing)
	require.NoError(t, j.Release(ctx))
	j = &other
	ack(mq.StreamScriptRetry, []int64{1, 2}, 0, 4, 5)
	r, err = j.Round(ctx, s)
	require.NoError(t, err)
	require.EqualValues(t, 9, r.EventsMissing)
	require.True(t, r.Latest.IsZero())
	ack(b.Events[0].Name, []int64{1, 2, 3, 4}, 0)
	ack(b.Events[1].Name, []int64{1, 2, 3, 4, 5}, 0)
	r, err = j.Round(ctx, s)
	require.NoError(t, err)
	require.Zero(t, r.EventsMissing)
	require.True(t, r.Latest.Equal(s.data.At.Add(-2*time.Second).Truncate(time.Millisecond)))
	backup := *j
	backup.Owner = idgen.New()
	standby, err = backup.Round(ctx, nil)
	require.NoError(t, err)
	require.Zero(t, standby.Lease)
	require.False(t, standby.Blocked)
	require.True(t, standby.Latest.Equal(r.Latest))
	s.data.Tracks[0].Tail = 0
	_, err = j.Round(ctx, s)
	require.ErrorIs(t, err, coverage.ErrIdentity)
	require.NoError(t, j.Block(ctx, false))
	require.NoError(t, j.Reject(ctx, 0))
	require.NoError(t, j.Block(ctx, true))
	require.ErrorIs(t, j.Activate(ctx, b, []string{"p0", "p1"}), coverage.ErrEvidence)
}

// 上下游采样之间切主、超时或时钟回拨时保留原始 U，不能把后续 INFO 冒充为有效目标。
type unstableSample struct {
	base   coverage.Sample
	second coverage.Sample
	fault  error
	calls  int
}

func (s *unstableSample) Sample(context.Context, bool) (coverage.Sample, error) {
	s.calls++
	if s.calls == 1 {
		return s.base, nil
	}
	return s.second, s.fault
}

func testRoundFaults(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, b := newJournal(t, d)
	s := newStreamSample(j, b).data
	require.NoError(t, j.Probe(ctx))
	wrong := *j
	wrong.Epoch = idgen.New()
	require.ErrorIs(t, wrong.Probe(ctx), coverage.ErrIdentity)
	require.ErrorIs(t, wrong.Activate(ctx, b, []string{"p0"}), coverage.ErrEvidence)
	require.ErrorIs(t, j.Reject(ctx, j.Partitions), coverage.ErrIdentity)
	require.ErrorIs(t, j.Activate(ctx, nil, nil), coverage.ErrEvidence)
	_, _, err := j.Confirm(ctx, nil)
	require.ErrorIs(t, err, coverage.ErrEvidence)
	_, _, err = j.Confirm(ctx, []coverage.Completion{
		{Stream: b.Uplink[0].Name, Sequences: []int64{1, 2}},
		{Stream: b.Uplink[1].Name, Sequences: []int64{1}},
	})
	require.NoError(t, err)
	testUnstableSamples(t, j, s)
	clockSkew := *j
	clockSkew.Clock = clock.NewFake(s.At.Add(5 * time.Minute))
	future := s
	future.At = clockSkew.Clock.Now()
	_, err = clockSkew.Round(ctx, &streamSample{data: future})
	require.ErrorContains(t, err, "时钟")
	s.At = s.At.Add(-time.Millisecond)
	_, err = j.Round(ctx, &streamSample{data: s})
	require.ErrorContains(t, err, "早于")
	require.NoError(t, d.Migrator.Conn(ctx).Exec("DELETE FROM ingest_progress WHERE stream='UPLINK_1'").Error)
	_, err = j.Round(ctx, &streamSample{data: s})
	require.ErrorIs(t, err, coverage.ErrIdentity)
	require.ErrorIs(t, j.Activate(ctx, b, []string{"p1", "p0"}), coverage.ErrIdentity)
}

func testUnstableSamples(t *testing.T, j *pg.Journal, s coverage.Sample) {
	t.Helper()
	for _, change := range []func(*unstableSample){
		func(v *unstableSample) { v.fault = errors.New("INFO unavailable") },
		func(v *unstableSample) { v.base.Uplink = nil },
		func(v *unstableSample) { v.base.At = v.base.At.Add(-3 * time.Second) },
		func(v *unstableSample) { v.base.At = v.base.At.Add(time.Millisecond) },
		func(v *unstableSample) { v.second.Retry = -1 },
		func(v *unstableSample) { v.second.Leadership[0]++ },
		func(v *unstableSample) { v.second.Digest[0]++ },
		func(v *unstableSample) { v.second.At = v.base.At.Add(-time.Millisecond) },
	} {
		v := &unstableSample{base: s, second: s}
		change(v)
		_, err := j.Round(t.Context(), v)
		require.Error(t, err)
	}
	var states []string
	const inspect = "SELECT state FROM ingest_checkpoint WHERE source_epoch=?"
	require.NoError(t, j.DB.Conn(t.Context()).Raw(inspect, j.Epoch).Scan(&states).Error)
	require.Equal(t, []string{coverage.Uplink}, states)
}
