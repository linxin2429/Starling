package workflow

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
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
	require.Equal(t, wf.SourceCheck{Target: 12, GapEnd: at.Add(clockMargin)}, p.check(12))
	require.True(t, p.check(13).Pending)
	require.NoError(t, p.advance([]wf.SourceReceipt{{Sequence: 11, Lost: true}}, at.Add(time.Hour)))
	require.Equal(t, at.Add(clockMargin), p.GapEnd)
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
	require.Equal(t, s.CheckedAt.Add(clockMargin), p.check(1).GapEnd)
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

// 认得出设备的缺口只留下记录。同一批中只要有一条认不出，界限就影响整个分区。
func TestProofLocatedGap(t *testing.T) {
	at := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	p := sourceRow{StreamSince: at.Add(-time.Hour), Sparse: []byte("[]")}
	owner := wf.SourceOwner{TenantID: idgen.NewString(), DeviceID: idgen.NewString()}
	require.NoError(t, p.advance([]wf.SourceReceipt{{Sequence: 1}, {Sequence: 2, Lost: true, Owner: owner}}, at))
	require.EqualValues(t, 2, p.Completed)
	require.Equal(t, at.Add(clockMargin), p.GapEnd, "上一版本据此停止判断")
	require.Equal(t, observe.GapDeadLetter.String(), p.GapReason)
	require.True(t, p.check(2).GapEnd.IsZero())
	require.Empty(t, p.wide)
	at = at.Add(time.Minute)
	require.NoError(t, p.advance([]wf.SourceReceipt{{Sequence: 3, Lost: true, Owner: owner}, {Sequence: 4, Lost: true}}, at))
	require.Equal(t, at.Add(clockMargin), p.check(4).GapEnd)
	require.Equal(t, []observe.GapReason{observe.GapDeadLetter}, p.wide)
}

// 上一版本发现缺口后直接确认上报，不留记录。它写入之后的两个巡检周期内都算缺口，没有缺口时只记下，第一个缺口出现才生效。
func TestProofLegacyWrite(t *testing.T) {
	at := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	legacy := at.Add(legacyWindow)
	p := sourceRow{UpdatedAt: at}
	require.True(t, p.boundary().IsZero(), "没有缺口时上一版本照常判断")
	p.GapEnd = at.Add(-time.Hour)
	require.Equal(t, legacy, p.boundary())
	p.PartitionGapEnd = at.Add(time.Hour)
	require.Equal(t, p.PartitionGapEnd, p.boundary())
	p.PartitionGapEnd, p.ScopedAt = time.Time{}, at
	require.True(t, p.boundary().IsZero())

	for _, tt := range []struct {
		name string
		gap  time.Time
		want time.Time
	}{
		{"alive", at.Add(time.Minute), legacy},
		{"last moment", legacy, legacy},
		{"exited", legacy.Add(time.Microsecond), time.Time{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := sourceRow{PartitionGapEnd: legacy, UpdatedAt: at, ScopedAt: at}
			require.True(t, p.boundary().IsZero())
			p.lose(1, 1, tt.gap, observe.GapDeadLetter, true)
			require.Equal(t, tt.want, p.boundary())
			p.lose(2, 2, legacy.Add(time.Hour), observe.GapDeadLetter, true)
			require.Equal(t, tt.want, p.boundary(), "已经生效的界限不受后来的设备缺口影响")
		})
	}
}

// 换代的界限必须晚于原有界限。已经从原界限之后计时的窗口，才会作废按旧流固定的截点。
func TestProofRetiredBoundary(t *testing.T) {
	at := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	for _, before := range []time.Time{{}, at, at.Add(clockMargin), at.Add(time.Minute)} {
		p := sourceRow{CheckedAt: at, PartitionGapEnd: before, GapEnd: before, UpdatedAt: at, ScopedAt: at}
		p.retire(at)
		require.True(t, p.boundary().After(before), before)
		require.False(t, p.boundary().Before(at.Add(clockMargin)))
		require.Equal(t, p.PartitionGapEnd, p.GapEnd)
		end := p.PartitionGapEnd
		p.renew(at, at)
		require.Equal(t, end, p.check(0).GapEnd)
		require.Equal(t, []observe.GapReason{observe.GapSourceRetired}, p.wide)
	}
}

// 恢复后的界限晚于封存时和上一版本写入时登记的界限。流没有更换时只保留现有流末尾以内的位置。
func TestProofRecover(t *testing.T) {
	at := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	sealed := func(completed uint64, sparse string) sourceRow {
		p := sourceRow{StreamSince: at.Add(-time.Hour), Completed: completed, TailSeq: 9, Sparse: []byte(sparse)}
		p.replace(at, observe.GapStreamReplaced)
		return p
	}
	for _, tt := range []struct {
		name      string
		completed uint64
		sparse    string
		tail      uint64
		want      uint64
		kept      string
	}{
		{"within", 4, `[{"First":6,"Last":8}]`, 9, 4, `[{"First":6,"Last":8}]`},
		{"split", 4, `[{"First":6,"Last":8},{"First":11,"Last":12}]`, 7, 4, `[{"First":6,"Last":7}]`},
		{"adjacent", 4, `[{"First":6,"Last":8}]`, 5, 4, `[]`},
		{"prefix", 8, `[{"First":10,"Last":12}]`, 5, 5, `[]`},
		{"empty", 3, `[]`, 0, 0, `[]`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := sealed(tt.completed, tt.sparse)
			before := p.boundary()
			require.NoError(t, p.recover(sourceRow{StreamSince: p.StreamSince, TailSeq: tt.tail}, at))
			require.False(t, p.sealed())
			require.Equal(t, tt.want, p.Completed)
			require.JSONEq(t, tt.kept, string(p.Sparse))
			require.True(t, p.boundary().After(before))
			require.Equal(t, at, p.CheckedAt)
		})
	}
	p := sealed(4, `[{"First":6,"Last":8}]`)
	p.PartitionGapEnd = at.Add(legacyWindow)
	next := at.Add(time.Second)
	require.NoError(t, p.recover(sourceRow{StreamSince: next, TailSeq: 9}, next))
	require.Equal(t, next, p.StreamSince)
	require.Zero(t, p.Completed)
	require.JSONEq(t, "[]", string(p.Sparse))
	require.Equal(t, sourceRecovered, p.GapReason)
	require.True(t, p.boundary().After(at.Add(legacyWindow)))

	p = sealed(4, "-")
	require.Error(t, p.recover(sourceRow{StreamSince: p.StreamSince, TailSeq: 9}, at))
	p = sealed(4, "-")
	require.NoError(t, p.recover(sourceRow{StreamSince: next}, next), "换成新流时不读取旧的处置记录")
}
