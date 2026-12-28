package latest

import (
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func qualified(id string, ms int64, value string) *eventv1.PropertyPoint {
	p := point(id, ms, value)
	p.RuleEligible = new(true)
	return p
}

func report(t time.Time) Update {
	return Update{
		TenantID: idgen.New(), DeviceID: idgen.New(), ProductID: idgen.New(), MID: idgen.New(), ModelVersion: 3,
		ReceiveTime: t, Points: []*eventv1.PropertyPoint{qualified("A", t.UnixMilli(), "7")},
	}
}

// 内存实现没有 EVAL_RO；此处只对固定脚本执行同一段 Lua，真实 RO 命令与权限由 Valkey 集成测试覆盖。
func project(t *testing.T, r *Reader, u Update, fields ...string) Snapshot {
	t.Helper()
	queries, err := projections(u.TenantID, map[uuid.UUID][]string{u.DeviceID: fields})
	require.NoError(t, err)
	q := queries[0]
	data, err := r.projection.Run(t.Context(), r.client, q.keys, q.fields...).Slice()
	require.NoError(t, err)
	return q.decode(r.epoch, data)
}

func TestProofMerge(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	server := miniredis.RunT(t)
	now := time.UnixMilli(1798128000123).UTC()
	server.SetTime(now)
	c := testClient(t, server.Addr(), "", "")
	epoch := idgen.New()
	w, err := NewProofWriter(c, epoch, clock.NewFake(now))
	require.NoError(t, err)
	r, err := NewRuleReader(c, epoch)
	require.NoError(t, err)
	u := report(now)
	key := Key(u.TenantID, u.DeviceID)
	pk := ProofKey(u.TenantID, u.DeviceID)
	require.Equal(t, cache.Slot(key), cache.Slot(pk))
	// P2 已经有普通回填标记，但没有本代证据，触发完整回填。
	require.NoError(t, NewWriter(c).MarkBackfilled(ctx, u.TenantID, u.DeviceID, nil))
	res := w.Apply(ctx, []Update{u, u})
	require.NoError(t, res[0].Err)
	require.Equal(t, res[0], res[1])
	require.False(t, res[0].Complete)
	require.Equal(t, now, res[0].FillTime)
	require.NotEqual(t, uuid.Nil, res[0].FillID)
	require.Equal(t, "backfill", project(t, r, u, "A").Missing["A"])
	require.Error(t, w.MarkBackfilled(ctx, u.TenantID, u.DeviceID, nil))
	require.Error(t, w.MarkProofBackfilled(ctx, u.TenantID, u.DeviceID, nil, BackfillEvidence{}))
	require.ErrorContains(t, w.MarkProofBackfilled(ctx, u.TenantID, u.DeviceID, nil, BackfillEvidence{FillID: idgen.New()}), "STALEFILL")
	ev := BackfillEvidence{FillID: res[0].FillID}
	require.NoError(t, w.MarkProofBackfilled(ctx, u.TenantID, u.DeviceID, u.Points, ev))
	require.Equal(t, "backfill", project(t, r, u, "A").Missing["A"])
	ev.HistoryComplete = true
	require.NoError(t, w.MarkProofBackfilled(ctx, u.TenantID, u.DeviceID, u.Points, ev))
	require.ErrorContains(t, w.MarkProofBackfilled(ctx, u.TenantID, u.DeviceID, nil, ev), "STALEFILL")
	require.Equal(t, "ineligible", project(t, r, u, "A").Missing["A"])
	// 未核实检查点，安全下界为填充时刻加 302 秒。
	update := func(at int64) Update {
		v := u
		v.ReceiveTime = now.Add(time.Duration(at) * time.Millisecond)
		v.Points = []*eventv1.PropertyPoint{qualified("A", v.ReceiveTime.UnixMilli(), "7")}
		return v
	}
	boundary := update(302000)
	good := update(302001)
	require.True(t, w.Apply(ctx, []Update{boundary})[0].Complete)
	require.Equal(t, "ineligible", project(t, r, u, "A").Missing["A"])
	got := w.Apply(ctx, []Update{good, good, boundary})
	for _, v := range got {
		require.NoError(t, v.Err)
		require.True(t, v.Complete)
	}
	s := project(t, r, u, "A", "B", "A")
	require.True(t, s.Complete)
	require.Len(t, s.Values, 1)
	require.Equal(t, "7", s.Values["A"].Value.GetStringValue())
	require.Equal(t, "absent", s.Missing["B"])
	p := s.Proofs["A"]
	require.Equal(t, u.MID, p.MID)
	require.Equal(t, u.ProductID, p.ProductID)
	require.Equal(t, u.ModelVersion, p.ModelVersion)
	require.Equal(t, good.ReceiveTime, p.ReceiveTime)
	require.Equal(t, good.ReceiveTime, p.SampleTime)
	require.Len(t, server.HGet(pk, "A"), 97)
	require.Equal(t, server.TTL(key), server.TTL(pk))
	wrong, err := NewRuleReader(c, idgen.New())
	require.NoError(t, err)
	require.Equal(t, "epoch", project(t, wrong, u, "A").Missing["A"])
	other := good
	other.MID = idgen.New()
	res = w.Apply(ctx, []Update{other, good, good})
	require.NoError(t, res[2].Err)
	require.Equal(t, "ineligible", project(t, r, u, "A").Missing["A"])
	next := update(302002)
	require.NoError(t, w.Apply(ctx, []Update{next})[0].Err)
	require.Len(t, project(t, r, u, "A").Values, 1)
	late := next
	late.Backfill = true
	late.Points = []*eventv1.PropertyPoint{qualified("A", next.ReceiveTime.UnixMilli(), "9")}
	require.NoError(t, w.Apply(ctx, []Update{late})[0].Err)
	display, err := r.Get(ctx, u.TenantID, u.DeviceID, nil)
	require.NoError(t, err)
	require.Equal(t, "9", display.Values["A"].Value.GetStringValue())
	require.Equal(t, "ineligible", project(t, r, u, "A").Missing["A"])
}

func TestProofMissingOrChanged(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	server := miniredis.RunT(t)
	now := time.UnixMilli(1798128000123).UTC()
	server.SetTime(now)
	client := testClient(t, server.Addr(), "", "")
	epoch := idgen.New()
	w, err := NewProofWriter(client, epoch, clock.NewFake(now))
	require.NoError(t, err)
	r, err := NewRuleReader(client, epoch)
	require.NoError(t, err)
	u := report(now.Add(2001 * time.Millisecond))
	key := Key(u.TenantID, u.DeviceID)
	pk := ProofKey(u.TenantID, u.DeviceID)
	empty := u
	empty.Points = nil
	apply := func(v Update) Result {
		result := w.Apply(ctx, []Update{v})[0]
		require.NoError(t, result.Err)
		return result
	}
	fill := BackfillEvidence{FillID: apply(empty).FillID, HistoryComplete: true, CheckpointReady: true}
	require.NoError(t, w.MarkProofBackfilled(ctx, u.TenantID, u.DeviceID, nil, fill))
	require.Empty(t, server.HGet(key, "@newest"))
	require.True(t, apply(u).Complete)
	require.Len(t, project(t, r, u, "A").Proofs, 1)
	v := u
	ms := u.ReceiveTime.UnixMilli()
	v.Points = []*eventv1.PropertyPoint{
		qualified("B", ms, "1"), qualified("B", ms, "2"), qualified("B", ms, "1"),
		qualified("C", ms-1, "1"), point("C", ms-1, "1"), qualified("C", ms, "2"),
		point("D", ms, "1"), qualified("D", ms, "1"), qualified("E", ms+1, "1"),
		qualified("F", ms, strings.Repeat("A", maxFieldSize)),
	}
	require.True(t, apply(v).Complete)
	s := project(t, r, u, "B", "C", "D", "E", "F")
	require.Len(t, s.Proofs, 1)
	require.Equal(t, "2", s.Values["C"].Value.GetStringValue())
	require.Equal(t, map[string]string{"B": "ineligible", "D": "ineligible", "E": "ineligible", "F": "oversized"}, s.Missing)
	proof := server.HGet(pk, "A")
	server.HSet(pk, "A", proof+"x")
	require.Equal(t, "oversized", project(t, r, u, "A").Missing["A"])
	server.HSet(pk, "A", server.HGet(pk, "C"))
	require.Equal(t, "corrupt", project(t, r, u, "A").Missing["A"])
	server.HSet(pk, "A", proof)
	server.HSet(key, "@proof_floor", "1")
	require.Equal(t, "floor", project(t, r, u, "A").Missing["A"])
	server.HSet(key, "@proof_floor", "1798128002123")
	server.Del(pk)
	require.True(t, apply(u).Complete)
	require.Equal(t, "ineligible", project(t, r, u, "A").Missing["A"])
	server.HSet(pk, "A", proof)
	server.HDel(key, "A")
	result := apply(u)
	require.False(t, result.Complete)
	server.Del(key)
	next := apply(u)
	require.NotEqual(t, result.FillID, next.FillID)
	require.Equal(t, "backfill", project(t, r, u, "A").Missing["A"])
}

func TestProofSafety(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c := testClient(t, miniredis.RunT(t).Addr(), "", "")
	_, err := NewProofWriter(c, uuid.Nil)
	require.Error(t, err)
	cluster := redis.NewClusterClient(&redis.ClusterOptions{ReadOnly: true})
	t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	_, err = NewRuleReader(&cache.Client{UniversalClient: cluster}, idgen.New())
	require.Error(t, err)
	u := report(time.Unix(1, 0))
	_, err = NewReader(c).GetManyFields(ctx, u.TenantID, nil)
	require.Error(t, err)
	queries := make(map[uuid.UUID][]string)
	for i := range 33 {
		queries[idgen.New()] = []string{"A"}
		_, err = projections(u.TenantID, queries)
		require.Equal(t, i == 32, err != nil)
	}
	fields := make([]string, 129)
	for i := range fields {
		fields[i] = idgen.NewString()
	}
	for _, ids := range [][]string{nil, {"@proof_epoch"}, {""}, fields} {
		_, err = projections(u.TenantID, map[uuid.UUID][]string{u.DeviceID: ids})
		require.Error(t, err)
	}
	_, err = projections(u.TenantID, map[uuid.UUID][]string{u.DeviceID: fields[:128]})
	require.NoError(t, err)
	w, err := NewProofWriter(c, idgen.New())
	require.NoError(t, err)
	for _, invalid := range []*eventv1.PropertyPoint{nil, point("@x", 1, "x"), point("A", 1, "\xff"), {Value: u.Points[0].GetValue(), SampleTime: &timestamppb.Timestamp{Seconds: -62135596801}}} {
		u.Points = []*eventv1.PropertyPoint{invalid}
		require.Error(t, w.Apply(ctx, []Update{u})[0].Err)
	}
	u.TenantID = uuid.Nil
	require.Error(t, w.Apply(ctx, []Update{u})[0].Err)
	require.Error(t, w.mergeResult(redis.NewCmdResult("broken", nil)).Err)
	input := make([]byte, 12)
	binary.BigEndian.PutUint32(input[8:], 1e9)
	require.True(t, proofTime(input).IsZero())
}

func FuzzProof(f *testing.F) {
	p := RuleProof{MID: idgen.New(), ProductID: idgen.New(), ModelVersion: 1, SampleTime: time.Unix(-2, 1), ReceiveTime: time.Unix(-1, 22)}
	f.Add(string(p.encode("a", "b", "c", []byte("d"))))
	f.Add("")
	f.Fuzz(func(t *testing.T, raw string) {
		v, ok := decodeProof("a", "b", "c", "d", raw)
		if ok {
			require.Equal(t, []byte(raw), v.encode("a", "b", "c", []byte("d")))
		}
	})
}

func TestProofClock(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := miniredis.RunT(t)
	now := time.UnixMilli(1798128000123).UTC()
	s.SetTime(now)
	c := testClient(t, s.Addr(), "", "")
	epoch, u := idgen.New(), report(now)
	_, err := NewProofWriter(c, epoch, nil)
	require.Error(t, err)
	w, err := NewProofWriter(c, epoch, clock.NewFake(now.Add(-2001*time.Millisecond)))
	require.NoError(t, err)
	require.ErrorIs(t, w.Apply(ctx, []Update{u})[0].Err, ErrUnavailable)
	require.False(t, s.Exists(Key(u.TenantID, u.DeviceID)))
	require.ErrorIs(t, w.Probe(ctx, u.TenantID, u.DeviceID), ErrUnavailable)
	w, err = NewProofWriter(c, epoch, clock.NewFake(now))
	require.NoError(t, err)
	res := w.Apply(ctx, []Update{u})[0]
	require.NoError(t, res.Err)
	s.SetTime(now.Add(-time.Millisecond))
	err = w.MarkProofBackfilled(ctx, u.TenantID, u.DeviceID, nil, BackfillEvidence{FillID: res.FillID, HistoryComplete: true})
	require.ErrorIs(t, err, ErrUnavailable)
	s.SetTime(now)
	require.ErrorIs(t, w.Apply(ctx, []Update{u})[0].Err, ErrUnavailable)
}

func TestStopSigning(t *testing.T) {
	t.Parallel()
	now := time.UnixMilli(1798128000123).UTC()
	c := testClient(t, miniredis.RunT(t).Addr(), "", "")
	w, err := NewProofWriter(c, idgen.New(), clock.NewFake(now))
	require.NoError(t, err)
	u := report(now)
	w.StopSigning()
	require.ErrorIs(t, w.Apply(t.Context(), []Update{u})[0].Err, ErrUnavailable)
	err = w.MarkProofBackfilled(t.Context(), u.TenantID, u.DeviceID, u.Points, BackfillEvidence{
		FillID: idgen.New(), HistoryComplete: true, CheckpointReady: true,
	})
	require.ErrorIs(t, err, ErrUnavailable)
}
