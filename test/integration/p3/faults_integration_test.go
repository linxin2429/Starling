//go:build integration

package p3

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"

	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/ruleengine/ruletest"
)

func inputAt(c *ruletest.Case, before re.Snapshot, n int) delivery {
	step := &c.Steps[n]
	return delivery{plan: c.Plan, prior: before, frame: step.Frame, input: step.Stimulus}
}

func (h *localHost) commit(t *testing.T, d delivery) re.Decision {
	t.Helper()
	result, duplicate, err := h.apply(t.Context(), d, "")
	require.NoError(t, err)
	require.False(t, duplicate)
	return result
}

func TestBoltRevisionConflicts(t *testing.T) {
	c := boundaryFixture(t)
	h := openFixture(t, c)
	first := h.commit(t, inputAt(c, c.Initial, 0))
	second := h.commit(t, inputAt(c, first.Next, 1))
	require.Equal(t, int64(1<<53), first.Next.Revision)
	require.Equal(t, int64(1<<53+1), second.Next.Revision)
	h.restart(t, c)
	committed := h.image(t)
	// 两次投递共享同一时间、代次和 MID，第一次读取了落后一个修订的快照。
	stale := inputAt(c, first.Next, 2)
	_, _, err := h.apply(t.Context(), stale, "")
	require.ErrorIs(t, err, staleRevision)
	require.Equal(t, committed, h.image(t))

	divergent := inputAt(c, second.Next, 2)
	divergent.prior.Count++
	_, _, err = h.apply(t.Context(), divergent, "")
	require.ErrorIs(t, err, divergentValue)
	require.Equal(t, committed, h.image(t))

	conflict := inputAt(c, c.Initial, 0)
	conflict.input.Envelope.Backfill = true
	_, _, err = h.apply(t.Context(), conflict, "")
	require.ErrorIs(t, err, conflictingInput)
	require.Equal(t, committed, h.image(t))

	forged := inputAt(c, second.Next, 2)
	forged.input.Envelope.TenantID = "019bbd03-5400-7000-8000-000001000099"
	forged.input.Envelope.Simulated = true
	_, _, err = h.apply(t.Context(), forged, "")
	require.ErrorIs(t, err, missingCapability)
	require.Equal(t, committed, h.image(t))

	correct := inputAt(c, second.Next, 2)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err = h.apply(ctx, correct, "")
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, committed, h.image(t))
	result := h.commit(t, correct)
	c.Steps[2].Check(t, result)
	require.Len(t, h.image(t)[actions], 1)
	h.replay(t, stale, h.image(t))
}

func TestBoltQueueIsolation(t *testing.T) {
	c := boundaryFixture(t)
	other := *c
	// 除租户外全部状态键、MID 相同。另一租户提前一秒，确保按到期顺序而非键顺序取出。
	other.Initial.Key.TenantID = "019bbd03-5400-7000-8000-000001000099"
	h := openFixture(t, c)
	require.NoError(t, h.activate(&other, availableFor(&other)))
	require.NoError(t, h.seed(other.Initial))
	require.ErrorIs(t, h.seed(other.Initial), staleRevision)
	a := h.commit(t, inputAt(c, c.Initial, 0))
	next := inputAt(&other, other.Initial, 0)
	e := &next.input.Envelope
	e.TenantID = other.Initial.Key.TenantID
	next.input.Now = next.input.Now.Add(-time.Second)
	e.EventTime, e.ReceiveTime = next.input.Now, next.input.Now
	r := e.Fields["temp"]
	r.SampleTime = next.input.Now
	e.Fields = map[string]re.Reading{"temp": r}
	b := h.commit(t, next)
	require.True(t, b.Next.FireTime.Before(a.Next.FireTime))
	h.restart(t, c)
	require.Len(t, h.queue, 2)
	require.Equal(t, b.Next.Key, h.queue[0].Key)
	require.Equal(t, a.Next.Key, h.queue[1].Key)
	image := h.image(t)
	require.Len(t, image[seen], 2)
	require.Len(t, image[states], 2)

	wake := inputAt(&other, b.Next, 2)
	wake.input.Envelope.TenantID = other.Initial.Key.TenantID
	wake.input.FireTime, wake.input.Generation = h.queue[0].Timer.FireTime, h.queue[0].Timer.Generation
	wake.input.Now = wake.input.FireTime
	wake.input.Envelope.EventTime, wake.input.Envelope.ReceiveTime = wake.input.Now, wake.input.Now
	_, _, err := h.apply(t.Context(), wake, "")
	require.ErrorIs(t, err, missingCapability)
	require.Equal(t, image, h.image(t))
	require.NoError(t, h.activate(&other, availableFor(&other)))
	decision := h.commit(t, wake)
	require.Len(t, decision.Actions, 1)
	require.Equal(t, "RAISE", decision.Actions[0].Signal)
	h.checkQueue(t, a.Next)
	key, err := encode(a.Next.Key)
	require.NoError(t, err)
	require.Equal(t, image[states][string(key)], h.image(t)[states][string(key)])
}

func TestBoltRejectCorruptRecovery(t *testing.T) {
	c := boundaryFixture(t)
	key, err := encode(c.Initial.Key)
	require.NoError(t, err)
	cases := []struct {
		name   string
		damage func(tx *bbolt.Tx) error
		want   error
	}{
		{"missing_bucket", func(tx *bbolt.Tx) error {
			return tx.DeleteBucket([]byte(states))
		}, invalidCheckpoint},
		{"state_version", func(tx *bbolt.Tx) error {
			b := tx.Bucket([]byte(states))
			data := bytes.Clone(b.Get(key))
			copy(data, "rstate/2")
			return b.Put(key, data)
		}, re.ErrInvalid},
		{"digest", func(tx *bbolt.Tx) error {
			b := tx.Bucket([]byte(states))
			data := bytes.Clone(b.Get(key))
			data[len(data)-1] ^= 1
			return b.Put(key, data)
		}, re.ErrInvalid},
		{"wrong_state_key", func(tx *bbolt.Tx) error {
			b := tx.Bucket([]byte(states))
			return b.Put([]byte("other"), bytes.Clone(b.Get(key)))
		}, invalidCheckpoint},
		{"missing_wait", func(tx *bbolt.Tx) error {
			return tx.Bucket([]byte(waits)).Delete(key)
		}, invalidWait},
		{"orphan_wait", func(tx *bbolt.Tx) error {
			b := tx.Bucket([]byte(waits))
			return b.Put([]byte("other"), bytes.Clone(b.Get(key)))
		}, invalidWait},
		{"wrong_generation", func(tx *bbolt.Tx) error {
			timer := *c.Steps[0].Expected.Timer
			timer.Generation++
			return putRecord(tx, waits, key, timer)
		}, invalidWait},
		{"wrong_time", func(tx *bbolt.Tx) error {
			timer := *c.Steps[0].Expected.Timer
			timer.FireTime = timer.FireTime.Add(time.Millisecond)
			return putRecord(tx, waits, key, timer)
		}, invalidWait},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := openFixture(t, c)
			h.commit(t, inputAt(c, c.Initial, 0))
			require.NoError(t, h.db.Update(tc.damage))
			path := h.db.Path()
			require.NoError(t, h.db.Close())
			h.db = nil
			recovered, err := openHost(path)
			if recovered != nil {
				require.NoError(t, recovered.db.Close())
			}
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, recovered)
		})
	}
}

func TestBoltWaitWriteIsAtomic(t *testing.T) {
	c := boundaryFixture(t)
	h := openFixture(t, c)
	key, err := encode(c.Initial.Key)
	require.NoError(t, err)
	before := h.image(t)
	d := c.Steps[0].Expected
	d.Timer = nil
	err = h.db.Update(func(tx *bbolt.Tx) error {
		return saveChange(tx, key, c.Initial, re.Observe, d)
	})
	require.ErrorIs(t, err, invalidWait)
	require.Equal(t, before, h.image(t))
	h.restart(t, c)
	require.Equal(t, before, h.image(t))
}
