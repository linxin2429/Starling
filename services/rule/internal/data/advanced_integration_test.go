//go:build integration

package data

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	wd "github.com/linxin2429/Starling/services/rule/internal/data/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

func TestAdvancedCatalogHandover(t *testing.T) {
	ctx := t.Context()
	pools := testkit.Open(t)
	r := openSurvivor(t, pools)
	bus, _ := releaseBus(t, pools.App)
	a := catalog.Actor{TenantID: r.Tenant, ID: r.User, Type: "USER", Direct: true, All: true}
	old := r.cat
	scene := catalog.Rule{Kind: "SCENE", DisplayName: "兼容性", Draft: scheduledDraft(t, 1)}
	scene, err := old.SaveRule(ctx, catalog.Change{Actor: a, Method: "CreateRule"}, scene, nil)
	require.NoError(t, err)
	checkLegacyReader(t, r.reader.Store, scene)
	b, err := old.SaveBinding(ctx, catalog.Change{Actor: a, Method: "CreateRuleBinding"},
		catalog.Binding{RuleID: scene.ID, DisplayName: "入口"})
	require.NoError(t, err)
	first := publishScheduled(t, old, a, scene, b)
	prev := completeScheduled(t, r, bus, old, a, first)
	q := wf.Selection{TenantID: r.Tenant, BindingID: b.ID, Kind: re.Cron, At: prev.EffectiveAt}
	v1, err := old.Select(ctx, q)
	require.NoError(t, err)
	require.Len(t, v1, 1)
	require.Equal(t, first.VersionID, v1[0].VersionID)
	require.Empty(t, v1[0].Plan.RequiredCapabilities())

	replica := func() *catalog.Catalog {
		c := catalog.NewWithRuntime(r.reader, releasePeers{releaseIDs: r.releaseIDs}, r.clock,
			idgen.NewString(), nil, re.Runtime{Advanced: true})
		c.SetRollout(r.includes, nil)
		c.Attach(r.runtime)
		return c
	}
	current := replica()
	edit := catalog.Change{Actor: a, Method: "UpdateRule", Expected: scene.Revision}
	scene.Draft = scheduledDraft(t, 2)
	scene, err = current.SaveRule(ctx, edit, scene, nil)
	require.NoError(t, err)
	checkLegacyReader(t, r.reader.Store, scene)
	saved, err := current.GetRule(ctx, a, scene.ID)
	require.NoError(t, err)
	require.Empty(t, saved.Diagnostics)
	require.Equal(t, scene.Draft.Raw, saved.Draft.Raw)
	require.Equal(t, []string{re.RuntimeV2}, saved.Draft.RequiredCapabilities)

	stale, err := old.WorkGuard(ctx, r.Tenant)
	require.NoError(t, err)
	second := publishScheduled(t, current, a, saved, b)
	require.ErrorIs(t, old.Refresh(ctx, r.Tenant), catalog.ErrRuntimeUnavailable)
	checkDeferredPublication(t, r, second)
	checkMixedReady(t, r, current, second, prev.Generation)
	next := completeScheduled(t, r, bus, current, a, second)
	require.Equal(t, prev.Generation+2, next.Generation)
	checkWorkHandover(t, r, current, stale, next.VersionID)
	q.At = next.EffectiveAt
	blocked, err := old.Select(ctx, q)
	require.ErrorIs(t, err, catalog.ErrRuntimeUnavailable)
	require.Empty(t, blocked)
	checkReloadedPlan(t, replica(), a, q, next, saved, v1[0])
}

type delayTracker struct {
	lro.StepContext
	checkpoint json.RawMessage
	progress   int
	due        time.Time
}

func (d *delayTracker) AdvanceAt(checkpoint, _ json.RawMessage, progress int, due time.Time) error {
	d.checkpoint, d.progress, d.due = checkpoint, progress, due
	return nil
}

func checkDeferredPublication(t *testing.T, r *releaseReplica, task catalog.Task) {
	t.Helper()
	step := PublishStep{Catalog: r.cat}
	now := r.clock.Now()
	input := &lro.Task{
		TenantID: uuid.MustParse(r.Tenant), CreatedAt: now, ProgressPercent: 21,
		Checkpoint: json.RawMessage(`{"Cursor":8000}`),
		Params:     json.RawMessage(`{"release":"` + task.ReleaseID + `"}`),
	}
	for i := range 5 {
		input.Attempt = i + 1
		prepared, err := step.Prepare(t.Context(), input)
		require.NoError(t, err, "缺能力不能耗尽当前步骤的五次投递")
		sc := &delayTracker{}
		require.NoError(t, step.Apply(t.Context(), nil, input, prepared, sc))
		require.Equal(t, input.Checkpoint, sc.checkpoint)
		require.Equal(t, input.ProgressPercent, sc.progress)
		require.Equal(t, now.Add(time.Second), sc.due)
	}
}

func checkWorkHandover(t *testing.T, r *releaseReplica, current *catalog.Catalog,
	stale func(context.Context) error, version string,
) {
	t.Helper()
	ctx := t.Context()
	// 旧副本在换代前已完成装载，但直到换代之后才开始领取事务。
	opts := r.storage.Options
	opts.WorkGuard = func(context.Context, string) (func(context.Context) error, error) { return stale, nil }
	_, ok, err := wd.NewStore(opts).ClaimCron(ctx, r.Tenant)
	require.ErrorIs(t, err, catalog.ErrConflict)
	require.False(t, ok)

	_, ok, err = r.storage.ClaimCron(ctx, r.Tenant)
	require.False(t, ok)
	require.ErrorIs(t, err, catalog.ErrRuntimeUnavailable)
	_, ok, err = r.storage.ClaimOccurrence(ctx, r.Tenant)
	require.False(t, ok)
	require.ErrorIs(t, err, catalog.ErrRuntimeUnavailable)
	actions, err := r.storage.Claim(ctx, r.Tenant, "ACTION", 1)
	require.Empty(t, actions)
	require.ErrorIs(t, err, catalog.ErrRuntimeUnavailable)
	timers, err := r.storage.ClaimTimers(ctx, r.Tenant, wf.Register, 1)
	require.Empty(t, timers)
	require.ErrorIs(t, err, catalog.ErrRuntimeUnavailable)

	// 不推进时钟，支持新图的副本应当立即取得新版本的第一个租约。
	opts.WorkGuard = current.WorkGuard
	cron, ok, err := wd.NewStore(opts).ClaimCron(ctx, r.Tenant)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, version, cron.VersionID)
	require.EqualValues(t, 1, cron.Lease)
}

func scheduledDraft(t *testing.T, version int) catalog.Draft {
	t.Helper()
	spec := re.CronSpec{Expression: "*/5 * * * *", TimeZone: "UTC", MisfirePolicy: "SKIP"}
	trigger := &rulev1.RuleTrigger{Source: &rulev1.RuleTrigger_Cron{Cron: &rulev1.RuleCron{
		Expression: spec.Expression, TimeZone: spec.TimeZone, MisfirePolicy: spec.MisfirePolicy,
	}}}
	nodes := []*rulev1.RuleNode{{
		Id: "done", Version: 1, Config: &rulev1.RuleNode_Stop{Stop: &rulev1.RuleStop{Reason: "ok"}},
	}}
	d := catalog.Draft{Definition: re.Definition{
		FormatVersion: version, EntryID: "done", Trigger: re.Trigger{Kind: re.Cron, Cron: spec},
		Nodes: []re.Node{{ID: "done", Version: 1, Stop: &re.Stop{Reason: "ok"}}},
	}}
	var msg proto.Message = &rulev1.RuleDefinition{FormatVersion: 1, Trigger: trigger, Nodes: nodes, EntryId: "done"}
	if version == 2 {
		d.RequiredCapabilities = []string{re.RuntimeV2}
		msg = &rulev1.AdvancedRuleDefinition{
			FormatVersion: 2, Trigger: trigger, Nodes: nodes, EntryId: "done", RequiredCapabilities: d.RequiredCapabilities,
		}
	}
	var err error
	d.Raw, err = proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	require.NoError(t, err)
	return d
}

func checkLegacyReader(t *testing.T, s *Store, r catalog.Rule) {
	t.Helper()
	var row struct{ Draft []byte }
	require.NoError(t, s.InTx(t.Context(), r.TenantID, func(ctx context.Context) error {
		return found(s.DB.Conn(ctx).Raw("SELECT draft FROM rule_definition WHERE tenant_id=? AND id=?",
			r.TenantID, r.ID).Scan(&row))
	}))
	var old struct {
		Raw        []byte
		Definition re.Definition
		Scripts    map[string]string
		Managed    catalog.Managed
	}
	err := decode(row.Draft, &old)
	if r.Draft.Definition.FormatVersion == 1 {
		require.NoError(t, err)
		require.Equal(t, r.Draft.Raw, old.Raw)
		require.Equal(t, 1, old.Definition.FormatVersion)
	} else {
		require.ErrorContains(t, err, "RequiredCapabilities")
	}
}

func publishScheduled(t *testing.T, c *catalog.Catalog, a catalog.Actor, r catalog.Rule, b catalog.Binding) catalog.Task {
	t.Helper()
	p := catalog.Publish{
		Change: catalog.Change{
			Actor: a, Method: "PublishRule", Reason: "测试切换", Expected: r.Revision, Digest: sha256.Sum256(r.Draft.Raw),
		},
		RuleID: r.ID, Operation: "PUBLISH", BindingRevisions: map[string]int64{b.ID: b.Revision},
		Grant: wf.Grant{
			ID: idgen.NewString(), AuthorizerID: a.ID, PrincipalType: "USER", Permissions: []string{"rule:rule:publish"},
			TenantEpoch: 1, PrincipalEpoch: 1, GrantEpoch: 1, OrgTreeVersion: 1,
		},
	}
	if len(r.Draft.RequiredCapabilities) > 0 {
		p.CapabilityDigest = re.CapabilityDigest(r.Draft.RequiredCapabilities)
	}
	preview, err := c.Preview(t.Context(), p)
	require.NoError(t, err)
	require.True(t, preview.Complete, preview.Diagnostics)
	p.Preview = preview.Digest
	task, err := c.Publish(t.Context(), p)
	require.NoError(t, err)
	return task
}

func completeScheduled(t *testing.T, r *releaseReplica, bus *mq.Conn, c *catalog.Catalog,
	a catalog.Actor, task catalog.Task,
) catalog.Task {
	t.Helper()
	runner := r.runner(t, bus, PublishStep{Catalog: c})
	defer startReleaseComponent(t, runner.Run)()
	var done catalog.Task
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		rows, err := c.Tasks(t.Context(), catalog.Query{Actor: a, ID: task.ID, Limit: 1}, "publish")
		require.NoError(check, err)
		require.Len(check, rows, 1)
		require.Equal(check, "SUCCEEDED", rows[0].State, rows[0].Failure)
		done = rows[0]
	}, 25*time.Second, 30*time.Millisecond)
	require.Equal(t, task.VersionID, done.VersionID)
	r.advance(t, done.EffectiveAt)
	return done
}

// 在任务消费者开始前，构造前一代仍在线、同代但摘要不符两种副本。两次都必须等待。
func checkMixedReady(t *testing.T, r *releaseReplica, c *catalog.Catalog, task catalog.Task, generation int64) {
	t.Helper()
	ctx := t.Context()
	mark, err := r.reader.Mark(ctx, r.Tenant, false)
	require.NoError(t, err)
	require.Equal(t, generation+1, mark.Generation)
	for i := range 2 {
		if i == 1 {
			_, err := r.reader.Cover(ctx, mark, r.name, sha256.Sum256([]byte("incompatible")))
			require.NoError(t, err)
		}
		work, err := c.Prepare(ctx, r.Tenant, task.ReleaseID)
		require.NoError(t, err)
		var step catalog.Step
		require.NoError(t, r.reader.InTx(ctx, r.Tenant, func(ctx context.Context) error {
			var locked string
			if err := found(r.reader.DB.Conn(ctx).Raw("SELECT id FROM rule_task WHERE tenant_id=? AND id=? FOR UPDATE",
				r.Tenant, task.ID).Scan(&locked)); err != nil {
				return err
			}
			var err error
			step, err = c.Apply(ctx, work, catalog.Checkpoint{})
			return err
		}))
		require.False(t, step.Done)
		require.Equal(t, r.clock.Now().Add(time.Second), step.RetryAt)
		snap, err := r.reader.Snapshot(ctx, r.Tenant)
		require.NoError(t, err)
		require.Equal(t, mark.Generation, snap.Generation)
		require.Len(t, snap.Releases, 2)
		require.Equal(t, task.ReleaseID, snap.Releases[0].ID)
		require.Equal(t, "PREPARING", snap.Releases[0].State)
		require.EqualValues(t, 1, snap.Releases[0].ReadyCount)
	}
	r.clock.Advance(5 * time.Second)
}

func checkReloadedPlan(t *testing.T, c *catalog.Catalog, actor catalog.Actor, q wf.Selection,
	next catalog.Task, saved catalog.Rule, previous wf.Binding,
) {
	t.Helper()
	versions, err := c.Versions(t.Context(), catalog.Query{Actor: actor, RuleID: saved.ID, Limit: 2})
	require.NoError(t, err)
	require.Len(t, versions, 2)
	require.Equal(t, next.VersionID, versions[0].ID)
	require.Equal(t, saved.Draft.Raw, versions[0].Spec.Draft.Raw)
	require.Equal(t, []string{re.RuntimeV2}, versions[0].Spec.Draft.RequiredCapabilities)
	require.Equal(t, 1, versions[1].Spec.Draft.Definition.FormatVersion)
	require.Empty(t, versions[1].Spec.Draft.RequiredCapabilities)
	active, err := c.Select(t.Context(), q)
	require.NoError(t, err)
	require.Len(t, active, 1)
	require.Equal(t, next.VersionID, active[0].VersionID)
	require.Equal(t, next.Generation, active[0].CatalogGeneration)
	require.Equal(t, []string{re.RuntimeV2}, active[0].Plan.RequiredCapabilities())
	require.NotEqual(t, previous.Plan.Digest(), active[0].Plan.Digest())
	q.At = next.EffectiveAt.Add(-time.Microsecond)
	prior, err := c.Select(t.Context(), q)
	require.NoError(t, err)
	require.Len(t, prior, 1)
	require.Equal(t, previous.VersionID, prior[0].VersionID)
	require.True(t, next.EffectiveAt.Equal(prior[0].ValidUntil))
	require.True(t, active[0].ValidUntil.IsZero())
	require.Equal(t, previous.Plan.Digest(), prior[0].Plan.Digest())
}
