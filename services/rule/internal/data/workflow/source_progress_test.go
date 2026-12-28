package workflow

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func TestProofProgressKeepsOutOfOrderGaps(t *testing.T) {
	at := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	p := sourceRow{Sparse: []byte("[]"), StreamSince: at.Add(-time.Hour)}
	add := func(want uint64, values ...uint64) {
		t.Helper()
		items := make([]wf.SourceReceipt, 0, len(values))
		for _, seq := range values {
			items = append(items, wf.SourceReceipt{Sequence: seq})
		}
		require.NoError(t, p.advance(items, at))
		require.Equal(t, want, p.Completed)
	}
	add(0, 5, 4, 7, 10, 10)
	add(2, 2, 1)
	add(2, 6, 9, 6)
	add(7, 3)
	add(10, 8)
	require.JSONEq(t, "[]", string(p.Sparse))
	require.True(t, p.GapEnd.IsZero())
	require.NoError(t, p.advance([]wf.SourceReceipt{{Sequence: 11, Lost: true}, {Sequence: 12}}, at))
	require.EqualValues(t, 12, p.Completed)
	require.EqualValues(t, 11, p.GapFirst)
	require.True(t, p.check(at, 12).Lost)
	require.True(t, p.check(at.Add(time.Second), 13).Pending)
	require.False(t, p.check(at.Add(time.Second), 12).Lost)
	require.NoError(t, p.advance([]wf.SourceReceipt{{Sequence: 11, Lost: true}}, at.Add(time.Hour)))
	require.Equal(t, at, p.GapEnd)
	for _, seq := range []uint64{0, math.MaxUint64} {
		require.Error(t, p.advance([]wf.SourceReceipt{{Sequence: seq}}, at))
	}
	for _, raw := range []string{"-", "[{}]", `[{"First":3,"Last":1}]`} {
		p.Sparse = []byte(raw)
		require.Error(t, p.advance(nil, at))
	}
}

func TestProofInspectionIsNotAnAckFloor(t *testing.T) {
	start := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	p := sourceRow{StreamSince: start, Sparse: []byte("[]")}
	s := sourceRow{CheckedAt: start.Add(time.Second), StreamSince: start, FirstSeq: 1, TailSeq: 33, Pending: 3}
	require.NoError(t, p.inspect(s, deviceSource))
	require.Equal(t, s.CheckedAt, p.StalledSince)
	s.CheckedAt = s.CheckedAt.Add(time.Minute)
	require.NoError(t, p.inspect(s, deviceSource))
	require.Equal(t, time.Minute, s.CheckedAt.Sub(p.StalledSince))
	require.Zero(t, p.Completed)
	s.Pending = 0
	s.AckFloor = 4
	require.NoError(t, p.inspect(s, deviceSource))
	require.True(t, p.StalledSince.IsZero())
	require.Equal(t, "MISSING_PROOF", p.GapReason)
	require.EqualValues(t, 1, p.GapFirst)
	require.EqualValues(t, 4, p.GapLast)
	require.True(t, p.check(start, 1).Lost)
	old := s
	s.CheckedAt = s.CheckedAt.Add(time.Second)
	s.FirstSeq = 10
	require.NoError(t, p.inspect(s, deviceSource))
	require.EqualValues(t, 9, p.GapLast)
	require.Equal(t, "RETENTION", p.GapReason)
	require.NoError(t, p.inspect(old, deviceSource))
	require.Equal(t, s.CheckedAt, p.CheckedAt)
	s.StreamSince = s.CheckedAt
	require.NoError(t, p.inspect(s, deviceSource))
	require.Equal(t, sourceReplaced, p.GapReason)
	require.Equal(t, start, p.StreamSince)
	require.EqualValues(t, 9, p.Completed)
	d := sourceRow{StreamSince: start}
	old.FirstSeq = 21
	require.NoError(t, d.inspect(old, "rule-notify"))
	require.Empty(t, d.GapReason)
	old.Unacked = 1
	require.NoError(t, d.inspect(old, "rule-notify"))
	old.FirstSeq = old.TailSeq + 1
	old.Unacked = 0
	require.NoError(t, d.inspect(old, "rule-notify"))
	require.Equal(t, "FILTERED_RETENTION", d.GapReason)
	require.Zero(t, d.Completed)
}

func TestProofBrokerLossWithoutFalseGaps(t *testing.T) {
	start := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	p := sourceRow{StreamSince: start, Sparse: []byte("[]")}
	require.NoError(t, p.advance([]wf.SourceReceipt{{Sequence: 1}, {Sequence: 5}, {Sequence: 8}}, start))
	now := sourceRow{StreamSince: start, CheckedAt: start.Add(time.Minute), FirstSeq: 1, TailSeq: 12, lost: []uint64{1, 5, 8}}
	require.NoError(t, p.inspect(now, deviceSource))
	require.Zero(t, p.GapLast)
	now.lost = []uint64{1, 2, 4, 9, 10}
	require.NoError(t, p.inspect(now, deviceSource))
	require.EqualValues(t, 2, p.GapFirst)
	require.EqualValues(t, 10, p.GapLast)
	require.EqualValues(t, 2, p.Completed)
	require.Equal(t, "BROKER_LOSS", p.GapReason)
	first := p.GapEnd
	now.CheckedAt = now.CheckedAt.Add(time.Minute)
	require.NoError(t, p.inspect(now, deviceSource))
	require.Equal(t, first, p.GapEnd)
	require.NoError(t, p.advance([]wf.SourceReceipt{{Sequence: 3}, {Sequence: 6}, {Sequence: 7}}, now.CheckedAt))
	require.EqualValues(t, 10, p.Completed)
	d := sourceRow{StreamSince: start}
	require.NoError(t, d.inspect(now, "rule-timer"))
	require.Equal(t, "BROKER_LOSS", d.GapReason)
	require.False(t, p.sealed())
	now.lost = nil
	now.unlocated = true
	require.NoError(t, p.inspect(now, deviceSource))
	require.True(t, p.sealed())
	require.Equal(t, lossUnknown, p.GapReason)
}
