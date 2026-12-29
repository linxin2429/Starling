package catalog

import (
	"encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

func secondDraft() Draft {
	def := stop(ruleengine.Manual)
	def.FormatVersion = 2
	return Draft{Definition: def, RequiredCapabilities: []string{ruleengine.RuntimeV2}, Raw: []byte("advanced")}
}

func TestLegacyDraftEncoding(t *testing.T) {
	type legacy struct {
		Raw        []byte
		Definition ruleengine.Definition
		Scripts    map[string]string
		Managed    Managed
	}
	old := legacy{Definition: stop(ruleengine.Manual)}
	before, err := json.Marshal(old, json.Deterministic(true))
	require.NoError(t, err)
	var draft Draft
	require.NoError(t, json.Unmarshal(before, &draft, json.RejectUnknownMembers(true)))
	after, err := json.Marshal(draft, json.Deterministic(true))
	require.NoError(t, err)
	require.Equal(t, before, after)
	v2, err := json.Marshal(secondDraft())
	require.NoError(t, err)
	require.Error(t, json.Unmarshal(v2, &old, json.RejectUnknownMembers(true)))
	empty, err := json.Marshal(legacy{}, json.Deterministic(true))
	require.NoError(t, err)
	var blank Draft
	require.NoError(t, json.Unmarshal(empty, &blank, json.RejectUnknownMembers(true)))
	require.NoError(t, blank.checkFormat(false))
}

func TestAdvancedDraftAdmission(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	item := Rule{Kind: "SCENE", DisplayName: "测试", Draft: secondDraft()}
	_, err := f.SaveRule(ctx, f.change(), item, nil)
	require.ErrorIs(t, err, ErrDenied)
	f.engine.Advanced = true
	for _, mutateDraft := range []func(*Draft){
		func(d *Draft) { d.Definition.FormatVersion = 0 },
		func(d *Draft) { d.Definition.FormatVersion = 1 },
		func(d *Draft) { d.Definition.FormatVersion = 3 },
		func(d *Draft) { d.Raw = nil },
		func(d *Draft) { d.RequiredCapabilities = nil },
		func(d *Draft) { d.RequiredCapabilities = []string{"unknown"} },
		func(d *Draft) { d.RequiredCapabilities = []string{ruleengine.RuntimeV2, ruleengine.RuntimeV2} },
	} {
		bad := item
		mutateDraft(&bad.Draft)
		_, err = f.SaveRule(ctx, f.change(), bad, nil)
		require.Error(t, err)
		require.Empty(t, f.store.rule.ID)
	}
	empty := item
	empty.Draft = Draft{}
	start, err := f.SaveRule(ctx, f.change(), empty, nil)
	require.NoError(t, err)
	start.Draft = item.Draft
	ch := f.change()
	ch.Expected = start.Revision
	other := start
	other.ID = "missing"
	_, err = f.SaveRule(ctx, ch, other, nil)
	require.ErrorIs(t, err, ErrMissing)
	other = start
	other.Kind = "FORWARD"
	_, err = f.SaveRule(ctx, ch, other, nil)
	require.Error(t, err)
	require.Equal(t, "SCENE", f.store.rule.Kind)
	saved, err := f.SaveRule(ctx, ch, start, nil)
	require.NoError(t, err)
	require.Empty(t, saved.Diagnostics)
	item.Draft.RequiredCapabilities[0] = "changed"
	require.Equal(t, []string{ruleengine.RuntimeV2}, saved.Draft.RequiredCapabilities)
	for _, expected := range []int64{0, start.Revision} {
		ch = f.change()
		ch.Expected = expected
		_, err = f.SaveRule(ctx, ch, saved, nil)
		require.ErrorIs(t, err, ErrConflict)
	}
	stale := saved
	stale.Revision = start.Revision
	ch = f.change()
	ch.Expected = saved.Revision
	_, err = f.SaveRule(ctx, ch, stale, nil)
	require.ErrorIs(t, err, ErrConflict)
	require.Equal(t, saved, f.store.rule)
	for _, old := range []Draft{{}, {Definition: stop(ruleengine.Manual)}} {
		replacement := saved
		replacement.Draft = old
		ch = f.change()
		ch.Expected = saved.Revision
		_, err = f.SaveRule(ctx, ch, replacement, nil)
		require.ErrorIs(t, err, ErrConflict)
		require.Equal(t, saved, f.store.rule)
	}
	f.engine.Advanced = false
	_, err = f.SaveRule(ctx, ch, saved, nil)
	require.ErrorIs(t, err, ErrDenied)
	other = saved
	other.Draft = Draft{}
	_, err = f.SaveRule(ctx, ch, other, nil)
	require.ErrorIs(t, err, ErrDenied)
	require.Equal(t, saved, f.store.rule)
}

func (f *rig) upgrade(t *testing.T, r Rule, b Binding) (Rule, Publish) {
	t.Helper()
	f.engine.Advanced = true
	r.Draft = secondDraft()
	ch := f.change()
	ch.Expected = r.Revision
	next, err := f.SaveRule(t.Context(), ch, r, nil)
	require.NoError(t, err)
	p := Publish{
		Change: f.change(), RuleID: r.ID, Operation: "PUBLISH",
		BindingRevisions: map[string]int64{b.ID: b.Revision},
		CapabilityDigest: ruleengine.CapabilityDigest(next.Draft.RequiredCapabilities),
	}
	p.Expected = next.Revision
	return next, p
}

func TestAdvancedPublishAndRollback(t *testing.T) {
	ctx := t.Context()
	f := setup(t)
	r, b := f.save(t, stop(ruleengine.Manual), Selector{})
	legacy, err := f.Publish(ctx, f.plan(t, r, b))
	require.NoError(t, err)
	f.advance(t, legacy.ReleaseID)
	next, p := f.upgrade(t, r, b)
	missing := p
	missing.Expected = 0
	_, err = f.Preview(ctx, missing)
	require.ErrorIs(t, err, ErrConflict)
	for _, digest := range [][32]byte{{}, ruleengine.CapabilityDigest([]string{"unknown"})} {
		missing = p
		missing.CapabilityDigest = digest
		_, err = f.Preview(ctx, missing)
		require.ErrorIs(t, err, ErrConflict)
		_, err = f.Publish(ctx, missing)
		require.ErrorIs(t, err, ErrConflict)
	}
	preview, err := f.Preview(ctx, p)
	require.NoError(t, err)
	require.True(t, preview.Complete, preview.Diagnostics)
	p.Preview = preview.Digest
	f.engine.Advanced = false
	_, err = f.Publish(ctx, p)
	require.ErrorIs(t, err, ErrDenied)
	require.Len(t, f.store.tasks, 1)
	f.engine.Advanced = true
	task, err := f.Publish(ctx, p)
	require.NoError(t, err)
	release := f.advance(t, task.ReleaseID)
	require.Equal(t, next.Draft, release.Version.Spec.Draft)
	for _, id := range []string{legacy.VersionID, task.VersionID} {
		p.Change = f.change()
		p.VersionID, p.Operation, p.Expected = id, "ROLLBACK", next.Revision
		missing = p
		missing.CapabilityDigest = [32]byte{}
		_, err = f.Preview(ctx, missing)
		require.ErrorIs(t, err, ErrConflict)
		preview, err = f.Preview(ctx, p)
		require.NoError(t, err)
		require.True(t, preview.Complete, preview.Diagnostics)
		missing.Preview = preview.Digest
		_, err = f.Publish(ctx, missing)
		require.ErrorIs(t, err, ErrConflict)
		p.Preview = preview.Digest
		task, err = f.Publish(ctx, p)
		require.NoError(t, err)
		release = f.advance(t, task.ReleaseID)
		require.Equal(t, next.Draft, f.store.rule.Draft)
		if id == legacy.VersionID {
			require.Equal(t, 1, release.Version.Spec.Draft.Definition.FormatVersion)
		} else {
			require.Equal(t, 2, release.Version.Spec.Draft.Definition.FormatVersion)
		}
	}
}

func TestLegacyDraftReplacingAdvancedBinding(t *testing.T) {
	ctx := t.Context()
	f := setup(t)
	r, b := f.save(t, stop(ruleengine.Manual), Selector{})
	_, p := f.upgrade(t, r, b)
	preview, err := f.Preview(ctx, p)
	require.NoError(t, err)
	require.True(t, preview.Complete, preview.Diagnostics)
	p.Preview = preview.Digest
	task, err := f.Publish(ctx, p)
	require.NoError(t, err)
	f.advance(t, task.ReleaseID)

	// 模拟草稿已经是旧格式、绑定仍指向高级版本，确认替换绑定也要核对能力。
	f.store.rule.Draft = r.Draft
	p.Change = f.change()
	p.Expected = f.store.rule.Revision
	preview, err = f.Preview(ctx, p)
	require.NoError(t, err)
	require.True(t, preview.Complete, preview.Diagnostics)
	p.Preview = preview.Digest
	p.CapabilityDigest = [32]byte{}
	_, err = f.Preview(ctx, p)
	require.ErrorIs(t, err, ErrConflict)
	_, err = f.Publish(ctx, p)
	require.ErrorIs(t, err, ErrConflict)
	require.Len(t, f.store.tasks, 1)
}

func TestEnableNeedsAllPinnedCapabilities(t *testing.T) {
	ctx := t.Context()
	f := setup(t)
	r, first := f.save(t, stop(ruleengine.Manual), Selector{})
	task, err := f.Publish(ctx, f.plan(t, r, first))
	require.NoError(t, err)
	f.advance(t, task.ReleaseID)
	second, err := f.SaveBinding(ctx, f.change(), Binding{RuleID: r.ID, DisplayName: "另一个绑定"})
	require.NoError(t, err)
	next, p := f.upgrade(t, r, second)
	preview, err := f.Preview(ctx, p)
	require.NoError(t, err)
	require.True(t, preview.Complete, preview.Diagnostics)
	p.Preview = preview.Digest
	task, err = f.Publish(ctx, p)
	require.NoError(t, err)
	f.advance(t, task.ReleaseID)
	stopAll := Publish{Change: f.change(), RuleID: r.ID, Operation: "DISABLE"}
	stopAll.Expected = next.Revision
	task, err = f.Publish(ctx, stopAll)
	require.NoError(t, err)
	f.advance(t, task.ReleaseID)
	startAll := Publish{Change: f.change(), RuleID: r.ID, Operation: "ENABLE"}
	startAll.Expected = next.Revision
	before := len(f.store.view.Releases)
	_, err = f.Publish(ctx, startAll)
	require.ErrorIs(t, err, ErrConflict)
	require.Len(t, f.store.view.Releases, before)
	startAll.CapabilityDigest = p.CapabilityDigest
	task, err = f.Publish(ctx, startAll)
	require.NoError(t, err)
	f.advance(t, task.ReleaseID)
	v, err := f.load(ctx, r.TenantID, false, true)
	require.NoError(t, err)
	for id, format := range map[string]int{first.ID: 1, second.ID: 2} {
		active, item := v.live(id)
		require.NotNil(t, item)
		require.True(t, item.Enabled)
		require.Equal(t, format, active.Version.Spec.Draft.Definition.FormatVersion)
	}
}

func TestInternalToggleKeepsAdvancedTarget(t *testing.T) {
	ctx := t.Context()
	f := setup(t)
	r, b := f.save(t, stop(ruleengine.Manual), Selector{})
	_, p := f.upgrade(t, r, b)
	preview, err := f.Preview(ctx, p)
	require.NoError(t, err)
	require.True(t, preview.Complete, preview.Diagnostics)
	p.Preview = preview.Digest
	task, err := f.Publish(ctx, p)
	require.NoError(t, err)
	initial := f.advance(t, task.ReleaseID)
	disable := f.controller(t, initial, b, ruleengine.DisableScene)
	_, err = f.Toggle(ctx, disable, false)
	require.NoError(t, err)
	stopped := f.advance(t, f.store.view.Releases[0].ID)
	require.False(t, stopped.Items[0].Enabled)
	enable := f.controller(t, stopped, b, ruleengine.EnableScene)
	_, err = f.Toggle(ctx, enable, true)
	require.NoError(t, err)
	resumed := f.advance(t, f.store.view.Releases[0].ID)
	require.True(t, resumed.Items[0].Enabled)
	require.Equal(t, initial.Version.Digest, resumed.Version.Digest)
	require.Equal(t, initial.Version.Spec.Draft, resumed.Version.Spec.Draft)
	require.Equal(t, initial.Grant, resumed.Grant)
}
