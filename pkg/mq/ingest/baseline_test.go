package ingest_test

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/mq/ingest"
)

func initialBaseline() ingest.Baseline {
	const epoch = "0190f3c2-7a4b-7c3d-8e5f-0123456789aa"
	start := time.Date(2026, 12, 1, 0, 0, 0, 1, time.UTC)
	pos := func(name string, n int64) ingest.Position {
		return ingest.Position{Name: name, CreatedAt: start, LastSeq: n}
	}
	return ingest.Baseline{
		Epoch: epoch, BlockSize: 4096, CapturedAt: start.Add(time.Hour),
		Uplink:      []ingest.Position{pos("UPLINK_0", 0), pos("UPLINK_1", 17)},
		ScriptRetry: pos("SCRIPT_RETRY", 0),
		Receipts:    pos("INGEST_RECEIPTS", 0),
		Events:      []ingest.Position{pos("EVENTS_0", 16), pos("EVENTS_1", 0)},
		Plans:       []ingest.Position{pos("PROC_PLAN_0", 0), pos("PROC_PLAN_1", 0)},
		GuardStream: pos("PROC_GUARD", 2),
		Guards: []ingest.Guard{
			{Epoch: epoch, Partition: 0, BlockSize: 4096, RetiredThrough: 0, GuardSeq: 2},
			{Epoch: epoch, Partition: 1, BlockSize: 4096, RetiredThrough: 17, GuardSeq: 1},
		},
	}
}

func TestReadBaseline(t *testing.T) {
	t.Parallel()
	b := initialBaseline()
	raw, err := json.Marshal(b)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "baseline.json")
	_, err = ingest.ReadBaseline(path)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	got, err := ingest.ReadBaseline(path)
	require.NoError(t, err)
	require.Equal(t, b, got)
	for _, tc := range []struct{ name, from, to string }{
		{"未知成员", "{", `{"extra":0,`},
		{"重复成员", "{", `{"block_size":4096,`},
		{"尾随内容", "}", `}{}`},
		{"水位缺失", `,"last_seq":0`, ""},
		{"水位为空", `"last_seq":0`, `"last_seq":null`},
		{"未指明分区", `"partition":0,`, ""},
		{"未指明关闭上界", `"retired_through":0,`, ""},
		{"错误分区", "EVENTS_0", "EVENTS_1"},
		{"错误共享流", "SCRIPT_RETRY", "UPLINK_0"},
		{"重号", `"guard_seq":1`, `"guard_seq":2`},
		{"非初始位序", `"last_seq":2`, `"last_seq":3`},
		{"来源未对齐", `"retired_through":17`, `"retired_through":18`},
		{"不合法的代次", b.Epoch, "invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Contains(t, string(raw), tc.from)
			mutated := strings.Replace(string(raw), tc.from, tc.to, 1)
			require.NoError(t, os.WriteFile(path, []byte(mutated), 0o600))
			_, err = ingest.ReadBaseline(path)
			require.ErrorIs(t, err, ingest.ErrInvalid)
		})
	}
	require.NoError(t, os.WriteFile(path, make([]byte, 2<<20+1), 0o600))
	_, err = ingest.ReadBaseline(path)
	require.ErrorIs(t, err, ingest.ErrInvalid)
	_, err = ingest.ReadBaseline(filepath.Dir(path))
	require.Error(t, err)
}

func TestReadGuardRecovery(t *testing.T) {
	t.Parallel()
	b := initialBaseline()
	path := filepath.Join(t.TempDir(), "recovery.json")
	recovery := func() ingest.GuardRecovery {
		r := ingest.GuardRecovery{CapturedAt: b.CapturedAt.Add(time.Hour), GuardStream: b.GuardStream, Guards: initialBaseline().Guards}
		r.GuardStream.LastSeq = 5 // 第 4、5 项是比较写校验槽。
		r.Guards[0].GuardSeq = 3
		r.Guards[0].RetiredThrough = 28
		return r
	}
	good := recovery()
	raw, err := json.Marshal(good)
	require.NoError(t, err)
	_, err = ingest.ReadGuardRecovery(path, b)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	got, err := ingest.ReadGuardRecovery(path, b)
	require.NoError(t, err)
	require.Equal(t, good, got)
	_, err = ingest.ReadGuardRecovery(path, ingest.Baseline{})
	require.ErrorIs(t, err, ingest.ErrInvalid)
	partial := strings.Replace(string(raw), `"partition":0,`, "", 1)
	require.NoError(t, os.WriteFile(path, []byte(partial), 0o600))
	_, err = ingest.ReadGuardRecovery(path, b)
	require.ErrorIs(t, err, ingest.ErrInvalid)
	for _, tc := range []struct {
		name   string
		damage func(r *ingest.GuardRecovery)
	}{
		{"不全", func(r *ingest.GuardRecovery) { r.Guards = r.Guards[:1] }},
		{"替换物理流", func(r *ingest.GuardRecovery) { r.GuardStream.CreatedAt = r.CapturedAt }},
		{"早于激活", func(r *ingest.GuardRecovery) { r.CapturedAt = r.GuardStream.CreatedAt }},
		{"占用其他初始位置", func(r *ingest.GuardRecovery) { r.Guards[1].GuardSeq = 2; r.Guards[1].RetiredThrough++ }},
		{"流位置倒退", func(r *ingest.GuardRecovery) { r.GuardStream.LastSeq = 1 }},
		{"同序号篡改", func(r *ingest.GuardRecovery) { r.Guards[1].RetiredThrough++ }},
		{"上界倒退", func(r *ingest.GuardRecovery) { r.Guards[1].RetiredThrough-- }},
		{"块长变化", func(r *ingest.GuardRecovery) { r.Guards[0].BlockSize++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := recovery()
			tc.damage(&r)
			require.ErrorIs(t, r.Validate(b), ingest.ErrInvalid)
		})
	}
}
