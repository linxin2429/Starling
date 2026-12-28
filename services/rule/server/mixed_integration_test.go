//go:build integration

package server

import (
	"testing"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
)

// 同一规则的两个绑定独立采用不同逻辑，整体启停后仍须返回各自原来的逻辑。
func (s *stack) mixed(t *testing.T, rule, first string) {
	ctx := s.ctx(t)
	r, err := s.rules.GetRule(ctx, &rulev1.GetRuleRequest{Name: rule})
	require.NoError(t, err)
	def := r.GetDefinition()
	def.GetNodes()[0].GetStop().Reason = "new"
	r, err = s.rules.UpdateRule(ctx, &rulev1.UpdateRuleRequest{
		Rule:       &rulev1.Rule{Name: rule, Etag: r.GetEtag(), Definition: def},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"definition"}},
	})
	require.NoError(t, err)
	second, err := s.rules.CreateRuleBinding(ctx, &rulev1.CreateRuleBindingRequest{
		Parent: rule, RequestId: uuid.NewV4().String(), RuleBinding: &rulev1.RuleBinding{DisplayName: "第二个入口"},
	})
	require.NoError(t, err)
	refs := []*rulev1.RuleBindingRevision{{Binding: second.GetName(), Revision: second.GetRevision()}}
	prev, err := s.rules.PreviewRule(ctx, &rulev1.PreviewRuleRequest{Name: rule, Etag: r.GetEtag(), Bindings: refs})
	require.NoError(t, err)
	require.True(t, prev.GetValid(), prev.GetDiagnostics())
	task, err := s.rules.PublishRule(ctx, &rulev1.PublishRuleRequest{
		Name: rule, Etag: r.GetEtag(), Bindings: refs, Reason: "更新新入口", RequestId: uuid.NewV4().String(),
		PreviewDigest: prev.GetPreviewDigest(),
	})
	require.NoError(t, err)
	s.waitTask(t, task)
	s.toggleBatch(t, r, first, second.GetName())
	for id, reason := range map[string]string{first: "ok", second.GetName(): "new"} {
		execution, err := s.rules.RunRule(ctx, &rulev1.RunRuleRequest{
			Name: rule, Binding: id, RequestId: uuid.NewV4().String(), InputJson: "{}",
		})
		require.NoError(t, err)
		version, err := s.rules.GetRuleVersion(ctx, &rulev1.GetRuleVersionRequest{Name: execution.GetVersion()})
		require.NoError(t, err)
		require.Equal(t, reason, version.GetDefinition().GetNodes()[0].GetStop().GetReason())
	}
}

func (s *stack) toggleBatch(t *testing.T, r *rulev1.Rule, first, second string) {
	ctx := s.ctx(t)
	assert := func(want bool) {
		for _, name := range []string{first, second} {
			b, err := s.rules.GetRuleBinding(ctx, &rulev1.GetRuleBindingRequest{Name: name})
			require.NoError(t, err)
			require.Equal(t, want, b.GetEnabled())
		}
		active, err := s.rules.ListRuleReleases(ctx, &rulev1.ListRuleReleasesRequest{
			Parent: r.GetName(), Filter: `state = "STATE_ACTIVE"`,
		})
		require.NoError(t, err)
		require.Len(t, active.GetRuleReleases(), 2)
		left, right := active.GetRuleReleases()[0], active.GetRuleReleases()[1]
		require.Equal(t, left.GetCatalogGeneration(), right.GetCatalogGeneration())
		require.Equal(t, left.GetEffectiveTime().AsTime(), right.GetEffectiveTime().AsTime())
	}
	off, err := s.rules.DisableRule(ctx, &rulev1.DisableRuleRequest{
		Name: r.GetName(), Etag: r.GetEtag(), Reason: "停用全部入口", RequestId: uuid.NewV4().String(),
	})
	require.NoError(t, err)
	s.waitTask(t, off)
	assert(false)
	on, err := s.rules.EnableRule(ctx, &rulev1.EnableRuleRequest{
		Name: r.GetName(), Etag: r.GetEtag(), Reason: "恢复全部入口", RequestId: uuid.NewV4().String(),
	})
	require.NoError(t, err)
	s.waitTask(t, on)
	assert(true)
}
