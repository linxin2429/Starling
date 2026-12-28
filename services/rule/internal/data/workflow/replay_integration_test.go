//go:build integration

package workflow

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/ruleengine/ruletest"
	"github.com/linxin2429/Starling/pkg/testutil"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type replayStore struct {
	*Store
	initial  re.Snapshot
	decision *re.Decision
}

func (r *replayStore) LoadState(
	ctx context.Context, k re.StateKey, at time.Time, digest [32]byte,
) (wf.Checkpoint, error) {
	cp, err := r.Store.LoadState(ctx, k, at, digest)
	if !cp.Found && r.initial.PossiblyActive {
		cp.Snapshot.PossiblyActive = true
	}
	return cp, err
}

func (r *replayStore) Commit(
	ctx context.Context, b wf.Batch, c wf.Catalog, d wf.Destinations,
) (wf.CommitResult, error) {
	out, err := r.Store.Commit(ctx, b, c, d)
	if err == nil && !out.Duplicate && len(b.Items) == 1 {
		r.decision = &b.Items[0].After
	}
	return out, err
}

func ruleCache(t *testing.T) *cache.Client {
	t.Helper()
	ctx := t.Context()
	vk, err := testutil.StartValkey(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, vk.Terminate()) })
	admin := vk.NewClient(t)
	pwd := rand.Text()
	require.NoError(t, admin.Do(ctx, "ACL", "SETUSER", "rule", "on", ">"+pwd,
		"~iot:rs:*", "+@all", "-@admin", "-@dangerous", "-keys", "-scan", "-randomkey").Err())
	cfg := cache.DefaultConfig("rule")
	cfg.Addrs = []string{vk.Addr}
	cfg.Username, cfg.Password, cfg.MaxRetries = "rule", pwd, -1
	c, err := cache.Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	return c
}

func goldenFlow(t *testing.T, x *rig) {
	x.db.Cache = ruleCache(t)
	defer func() { x.db.Cache = nil }()
	t.Run("commit_and_restart", func(t *testing.T) { commitAndRestart(t, x) })
	all := ruletest.Load(t)
	for i := range all {
		c := &all[i]
		t.Run(c.Name, func(t *testing.T) {
			clk := clock.NewFake(c.Initial.ValidFrom)
			opts := x.db.Options
			opts.Clock = clk
			host := newRig(t, NewStore(opts), clk)
			host.device()
			k := c.Initial.Key
			host.tenant = k.TenantID
			b := &host.cat.b
			b.TenantID, b.BindingID, b.DeviceID, b.StateEpoch = k.TenantID, k.BindingID, k.ObjectID, k.Epoch
			b.ProductID, b.ValidFrom = c.Steps[0].Stimulus.Envelope.ProductID, c.Initial.ValidFrom
			b.Plan, b.Definition, b.Parameters = c.Plan, c.Plan.Definition(), c.Steps[0].Frame.Params
			b.Members[0].BindingID, b.Members[0].DeviceID, b.Members[0].ProductID = b.BindingID, b.DeviceID, b.ProductID
			store := &replayStore{Store: host.db, initial: c.Initial}
			host.engine.Store = store
			if c.Initial.Revision > 0 {
				seedRevision(t, store)
			}
			for j := range c.Steps {
				step := &c.Steps[j]
				t.Run(fmt.Sprintf("%02d", j+1), func(t *testing.T) { replayStep(t, host, store, step, j) })
			}
		})
	}
}

func seedRevision(t *testing.T, s *replayStore) {
	t.Helper()
	state := s.initial
	k := state.Key
	ctx := t.Context()
	data, err := state.MarshalBinary()
	require.NoError(t, err)
	head, id := uid(), uid()
	material, err := s.seal(ctx, aad(k.TenantID, "rule_state", "snapshot", id), data)
	require.NoError(t, err)
	at := state.ValidFrom
	require.NoError(t, s.transaction(ctx, k.TenantID, func(_ context.Context, tx *gorm.DB) error {
		err := one(tx.Exec(`INSERT INTO rule_state_head(id,tenant_id,binding_id,object_type,object_id,node_id,
   state_id,state_epoch,semantic,valid_from,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`,
			head, k.TenantID, k.BindingID, k.ObjectType, k.ObjectID, k.NodeID, id, k.Epoch, state.Semantic[:], at,
			at, at))
		if err != nil {
			return err
		}
		return one(tx.Exec(`INSERT INTO rule_state(id,tenant_id,head_id,state_epoch,state_revision,wait_id,
   semantic,valid_from,active,possibly_active,state_digest,snapshot,key_version,created_at,updated_at)
   VALUES (?,?,?,?,?,?,?,?,false,false,?,?,?,?,?)`, id, k.TenantID, head, k.Epoch, state.Revision, uid(),
			state.Semantic[:], at, material.digest[:], material.cipher, material.key(), at, at))
	}))
}

func replayStep(t *testing.T, x *rig, s *replayStore, step *ruletest.Step, index int) {
	t.Helper()
	ctx := t.Context()
	st := step.Stimulus
	x.clk.Set(st.Now)
	s.decision = nil
	before := s.initial
	cp := x.checkpoint(t)
	if cp.Found {
		before = cp.Snapshot
	}
	// 被宿主直接过滤的模拟、补录和陈旧到期也对照从持久状态重放的完整决定。
	computed, err := x.cat.b.Plan.Step(ctx, step.Frame, before, st)
	require.NoError(t, err)
	step.Check(t, computed)
	in := wf.Input{
		Consumer: "rule-eval", ObjectType: "DEVICE", Envelope: st.Envelope,
		Digest: sha256.Sum256([]byte(st.Envelope.MID)),
	}
	if st.Kind == re.Wake {
		replayWake(t, x, st, computed)
	} else {
		out, err := x.engine.Process(ctx, in)
		require.NoError(t, err)
		if s.decision != nil {
			in.Redelivered = true
			dup, err := x.engine.Process(ctx, in)
			require.NoError(t, err)
			require.True(t, dup.Duplicate)
			require.Len(t, dup.Executions, len(out.Executions))
		}
	}
	if s.decision != nil {
		step.Check(t, *s.decision)
	}
	expected := before
	if computed.Changed {
		require.NotNil(t, s.decision)
		expected = computed.Next
	}
	if expected.Revision != 0 {
		verifyProjection(t, x, expected, index)
	}
}

func replayWake(t *testing.T, x *rig, st re.Stimulus, computed re.Decision) {
	t.Helper()
	ctx := t.Context()
	id := st.Envelope.MID
	cp := x.checkpoint(t)
	proof := wf.TimerProof{
		TenantID: x.tenant, Kind: "wait", ID: cp.WaitID, FireID: id, MID: id, Generation: st.Generation,
		FireAt: st.FireTime, Digest: sha256.Sum256([]byte(id)),
	}
	if computed.Changed {
		rows, err := x.db.ClaimTimers(ctx, x.tenant, wf.Register, 4)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		w := rows[0]
		require.Equal(t, st.Generation, w.Generation)
		require.Equal(t, st.FireTime, w.FireAt.UTC())
		proof.PayloadDigest = sha256.Sum256(w.Payload)
		require.NoError(t, x.db.ApplyTimer(ctx, w, proof, wf.Registered, "", st.Now.Add(time.Minute)))
	}
	require.NoError(t, x.engine.ObserveTimer(ctx, proof))
	require.NoError(t, x.engine.ObserveTimer(ctx, proof))
	count, err := x.engine.TickTimers(ctx, x.tenant, wf.Settle, 32)
	require.NoError(t, err)
	require.Equal(t, computed.Changed, count == 1)
}

func verifyProjection(t *testing.T, x *rig, s re.Snapshot, index int) {
	t.Helper()
	ctx := t.Context()
	data, err := s.MarshalBinary()
	require.NoError(t, err)
	key := stateKey(s.Key)
	saved, err := x.db.Cache.Get(ctx, key).Bytes()
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("%019d", s.Revision), string(saved[:19]))
	require.Equal(t, data, saved[19:])
	if index%2 == 0 {
		require.NoError(t, x.db.Cache.Del(ctx, key).Err())
	} else {
		// 低修订写入不得覆盖新版本，同代不同摘要必须按 PG 修复。
		old := s
		old.Revision--
		x.db.cacheState(ctx, old, []byte("stale"))
		current, err := x.db.Cache.Get(ctx, key).Bytes()
		require.NoError(t, err)
		require.Equal(t, saved, current)
		x.db.cacheState(ctx, s, []byte("corrupt"))
	}
	restored := x.checkpoint(t)
	require.True(t, restored.Found)
	require.Equal(t, s.Revision, restored.Snapshot.Revision)
	repaired, err := x.db.Cache.Get(ctx, key).Bytes()
	require.NoError(t, err)
	require.Equal(t, saved, repaired)
}

// commitAndRestart 在提交的最后一步注入失败，验证同一输入的回滚、丢失确认与超时租约恢复。
func commitAndRestart(t *testing.T, x *rig) {
	x.device()
	x.compile(t, monitor())
	ctx := t.Context()
	sched := &testScheduler{}
	x.engine.Scheduler = sched
	in := x.point(11)
	x.cat.diagnoseErr = corrupt()
	_, err := x.engine.Process(ctx, in)
	require.Error(t, err)
	require.False(t, x.checkpoint(t).Found)
	_, found, err := x.db.Committed(ctx, in)
	require.NoError(t, err)
	require.False(t, found)
	x.cat.diagnoseErr = nil
	_, err = x.engine.Process(ctx, in)
	require.NoError(t, err)
	in.Redelivered = true
	dup, err := x.engine.Process(ctx, in)
	require.NoError(t, err)
	require.True(t, dup.Duplicate)
	x.tick(t, wf.Register)
	x.clk.Advance(10 * time.Second)
	require.NoError(t, x.engine.ObserveTimer(ctx, sched.proof))
	before := x.checkpoint(t)
	x.cat.diagnoseErr = corrupt()
	_, err = x.engine.TickTimers(ctx, x.tenant, wf.Settle, 1)
	require.Error(t, err)
	require.Equal(t, before.Snapshot.Revision, x.checkpoint(t).Snapshot.Revision)
	stale, err := x.db.Claim(ctx, x.tenant, "ACTION", 1)
	require.NoError(t, err)
	require.Empty(t, stale)
	x.cat.diagnoseErr = nil
	fresh := NewStore(x.db.Options)
	deps := x.engine.Dependencies
	deps.Store = fresh
	x.engine = wf.New(deps)
	require.NoError(t, fresh.Cache.Del(ctx, stateKey(before.Snapshot.Key)).Err())
	x.clk.Advance(leaseDuration)
	x.tick(t, wf.Settle)
	after := x.checkpoint(t)
	require.Equal(t, before.Snapshot.Revision+1, after.Snapshot.Revision)
	require.True(t, after.Snapshot.Active)
	require.NoError(t, x.engine.ObserveTimer(ctx, sched.proof))
	require.Equal(t, "RAISE", x.claim(t, "ACTION").Intent.Signal)
}
