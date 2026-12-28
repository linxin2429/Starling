//go:build integration

package p3

import (
	"bytes"
	"encoding/json/v2"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"

	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/ruleengine/ruletest"
)

func openFixture(t *testing.T, c *ruletest.Case) *localHost {
	t.Helper()
	h, err := openHost(filepath.Join(t.TempDir(), "state.db"))
	require.NoError(t, err)
	t.Cleanup(func() {
		if h.db != nil {
			require.NoError(t, h.db.Close())
		}
	})
	require.NoError(t, h.activate(c, availableFor(c)))
	require.NoError(t, h.seed(c.Initial))
	return h
}

func (h *localHost) restart(t *testing.T, c *ruletest.Case) {
	t.Helper()
	path := h.db.Path()
	require.NoError(t, h.db.Close())
	h.db = nil
	next, err := openHost(path)
	require.NoError(t, err)
	*h = *next
	require.Empty(t, h.active)
	require.NoError(t, h.activate(c, availableFor(c)))
}

type diskImage map[string]map[string][]byte

// 保留所有桶的键和值，用于在重启、故障注入和重投前后严格比较持久结果。
func (h *localHost) image(t *testing.T) diskImage {
	t.Helper()
	image := make(diskImage)
	require.NoError(t, h.db.View(func(tx *bbolt.Tx) error {
		return tx.ForEach(func(name []byte, bucket *bbolt.Bucket) error {
			records := make(map[string][]byte)
			image[string(name)] = records
			return bucket.ForEach(func(key, value []byte) error {
				records[string(key)] = bytes.Clone(value)
				return nil
			})
		})
	}))
	return image
}

func (img diskImage) checkStep(t *testing.T, d delivery, step *ruletest.Step, index, outputs int) re.Snapshot {
	t.Helper()
	id, err := d.inputID()
	require.NoError(t, err)
	require.Len(t, img[seen], index+1)
	require.Len(t, img[results], index+1)
	require.Len(t, img[actions], outputs)
	require.Contains(t, img[seen], string(id))
	var saved re.Decision
	require.NoError(t, json.Unmarshal(img[results][string(id)], &saved, json.RejectUnknownMembers(true)))
	step.Check(t, saved)
	for i := range step.Expected.Actions {
		intent := &step.Expected.Actions[i]
		encoded, err := encode(intent)
		require.NoError(t, err)
		require.Equal(t, encoded, img[actions][string(id)+"\x00"+intent.Path])
	}
	want := step.Expected.Next
	if want.Revision == 0 {
		require.Empty(t, img[states])
		return d.prior
	}
	key, err := encode(want.Key)
	require.NoError(t, err)
	// 除语义相同外，持久检查点与游标也须与固定期望的二进制编码完全相同。
	if step.Expected.Cursor != nil {
		desired, err := step.Expected.Cursor.MarshalBinary()
		require.NoError(t, err)
		actual, err := saved.Cursor.MarshalBinary()
		require.NoError(t, err)
		require.Equal(t, desired, actual)
	}
	raw := img[states][string(key)]
	wantRaw, err := want.MarshalBinary()
	require.NoError(t, err)
	require.Equal(t, wantRaw, raw)
	var next re.Snapshot
	require.NoError(t, next.UnmarshalBinary(raw))
	roundTrip, err := next.MarshalBinary()
	require.NoError(t, err)
	require.Equal(t, raw, roundTrip)
	saved.Next = next
	step.Check(t, saved)
	return next
}

func (h *localHost) checkQueue(t *testing.T, want re.Snapshot) {
	t.Helper()
	if want.FireTime.IsZero() {
		require.Empty(t, h.queue)
		return
	}
	require.Equal(t, []scheduled{{Key: want.Key, Timer: re.TimerIntent{FireTime: want.FireTime, Generation: want.Generation}}}, h.queue)
}

// 每次到期先关闭数据库。有效交付从重建的本地队列读取，迟到的旧代次按原登记重投。
func (h *localHost) deliverTimer(t *testing.T, c *ruletest.Case, d *delivery, changed bool) {
	t.Helper()
	h.restart(t, c)
	h.checkQueue(t, d.prior)
	if !changed {
		return
	}
	require.NotEmpty(t, h.queue)
	first := h.queue[0]
	require.Equal(t, d.prior.Key, first.Key)
	require.False(t, d.input.Now.Before(first.Timer.FireTime))
	require.Equal(t, d.input.FireTime, first.Timer.FireTime)
	require.Equal(t, d.input.Generation, first.Timer.Generation)
	d.input.FireTime, d.input.Generation = first.Timer.FireTime, first.Timer.Generation
}

func (h *localHost) submit(t *testing.T, c *ruletest.Case, d delivery, step *ruletest.Step, inject failure) {
	t.Helper()
	if d.input.Kind == re.Wake {
		h.deliverTimer(t, c, &d, step.Expected.Changed)
	}
	if inject == abortBeforeCommit {
		previous := h.image(t)
		_, _, err := h.apply(t.Context(), d, inject)
		require.ErrorIs(t, err, abortBeforeCommit)
		h.restart(t, c)
		require.Equal(t, previous, h.image(t), "事务未完全回滚")
		h.checkQueue(t, d.prior)
		inject = ""
	}
	got, duplicate, err := h.apply(t.Context(), d, inject)
	require.False(t, duplicate)
	if inject == lostCommitAck {
		require.ErrorIs(t, err, lostCommitAck)
		h.restart(t, c)
		return
	}
	require.NoError(t, err)
	step.Check(t, got)
}

func (h *localHost) replay(t *testing.T, d delivery, committed diskImage) {
	t.Helper()
	d.input.Now = d.input.Now.Add(time.Minute)
	decision, duplicate, err := h.apply(t.Context(), d, "")
	require.NoError(t, err)
	require.True(t, duplicate)
	require.Empty(t, decision)
	require.Equal(t, committed, h.image(t), "重投不得产生第二份结果、计数、待办或动作")
}

func runGolden(t *testing.T, c *ruletest.Case, inject failure) {
	t.Helper()
	h := openFixture(t, c)
	state := c.Initial
	emitted := 0
	for index := range c.Steps {
		step := &c.Steps[index]
		t.Logf("向量 %s，提交前缀 1..%d，节点 %s，MID %s", c.Name, index+1, state.Key.NodeID, step.Stimulus.Envelope.MID)
		d := delivery{plan: c.Plan, prior: state, frame: step.Frame, input: step.Stimulus}
		h.submit(t, c, d, step, inject)
		emitted += len(step.Expected.Actions)
		committed := h.image(t)
		state = committed.checkStep(t, d, step, index, emitted)
		h.checkQueue(t, step.Expected.Next)
		h.replay(t, d, committed)
	}
	last := h.image(t)
	h.restart(t, c)
	require.Equal(t, last, h.image(t))
	h.checkQueue(t, state)
	// 延后多个修订的旧交付不能重置状态或使已取消的定时重新入队。
	first := c.Steps[0]
	h.replay(t, delivery{plan: c.Plan, prior: c.Initial, frame: first.Frame, input: first.Stimulus}, last)
}

func TestBoltGoldenDecisions(t *testing.T) {
	all := ruletest.Load(t)
	for i := range all {
		c := &all[i]
		t.Run(c.Name, func(t *testing.T) {
			t.Run("commit", func(t *testing.T) { runGolden(t, c, "") })
			t.Run("rollback", func(t *testing.T) { runGolden(t, c, abortBeforeCommit) })
			t.Run("lost_ack", func(t *testing.T) { runGolden(t, c, lostCommitAck) })
		})
	}
}

func boundaryFixture(t *testing.T) *ruletest.Case {
	t.Helper()
	all := ruletest.Load(t)
	i := slices.IndexFunc(all, func(c ruletest.Case) bool { return c.Initial.Revision == 1<<53-1 })
	require.NotEqual(t, -1, i)
	return &all[i]
}
