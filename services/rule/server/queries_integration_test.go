//go:build integration

package server

import (
	"testing"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func (s *stack) history(t *testing.T, r *rulev1.Rule, b *rulev1.RuleBinding, task *rulev1.RulePublishTask) {
	ctx := s.ctx(t)
	rules, err := s.rules.ListRules(ctx, &rulev1.ListRulesRequest{Filter: `display_name = "巡检"`})
	require.NoError(t, err)
	require.Equal(t, int32(1), rules.GetTotalSize())
	require.Equal(t, r.GetName(), rules.GetRules()[0].GetName())
	groups, err := s.rules.ListRuleBindings(ctx, &rulev1.ListRuleBindingsRequest{Parent: r.GetName()})
	require.NoError(t, err)
	require.Equal(t, int32(1), groups.GetTotalSize())
	require.Equal(t, b.GetName(), groups.GetRuleBindings()[0].GetName())
	binding, err := s.rules.GetRuleBinding(ctx, &rulev1.GetRuleBindingRequest{Name: b.GetName()})
	require.NoError(t, err)
	require.True(t, binding.GetEnabled())
	versions, err := s.rules.ListRuleVersions(ctx, &rulev1.ListRuleVersionsRequest{Parent: r.GetName()})
	require.NoError(t, err)
	require.Equal(t, int32(1), versions.GetTotalSize())
	require.Equal(t, task.GetVersion(), versions.GetRuleVersions()[0].GetName())
	version, err := s.rules.GetRuleVersion(ctx, &rulev1.GetRuleVersionRequest{Name: task.GetVersion()})
	require.NoError(t, err)
	require.Equal(t, int64(1), version.GetVersionNumber())
	releases, err := s.rules.ListRuleReleases(ctx, &rulev1.ListRuleReleasesRequest{
		Parent: r.GetName(), Filter: `state = "STATE_ACTIVE"`,
	})
	require.NoError(t, err)
	require.Equal(t, int32(1), releases.GetTotalSize())
	require.Equal(t, task.GetRelease(), releases.GetRuleReleases()[0].GetName())
	release, err := s.rules.GetRuleRelease(ctx, &rulev1.GetRuleReleaseRequest{Name: task.GetRelease()})
	require.NoError(t, err)
	require.Positive(t, release.GetReadyReplicaCount())
	require.Equal(t, rulev1.RuleRelease_STATE_ACTIVE, release.GetState())
	tasks, err := s.rules.ListRulePublishTasks(ctx, &rulev1.ListRulePublishTasksRequest{Filter: `state = "STATE_SUCCEEDED"`})
	require.NoError(t, err)
	require.NotEmpty(t, tasks.GetRulePublishTasks())
	require.Equal(t, task.GetName(), tasks.GetRulePublishTasks()[0].GetName())
}

func (s *stack) visibility(t *testing.T, r *rulev1.Rule, task *rulev1.RulePublishTask, run *rulev1.RuleExecution) {
	ctx := s.ctx(t)
	got, err := s.rules.GetRuleExecution(ctx, &rulev1.GetRuleExecutionRequest{Name: run.GetName()})
	require.NoError(t, err)
	require.Equal(t, run.GetInputMid(), got.GetInputMid())
	history, err := s.rules.ListRuleExecutions(ctx, &rulev1.ListRuleExecutionsRequest{
		Filter: `rule = "` + r.GetName() + `" AND status = "SUCCEEDED"`,
	})
	require.NoError(t, err)
	require.Len(t, history.GetRuleExecutions(), 1)
	require.Equal(t, run.GetName(), history.GetRuleExecutions()[0].GetName())
	actions, err := s.rules.ListRuleActions(ctx, &rulev1.ListRuleActionsRequest{Parent: run.GetName()})
	require.NoError(t, err)
	require.Empty(t, actions.GetRuleActions())
	other := s.actor(t, s.tenant, idgen.NewString())
	_, err = s.rules.GetRulePublishTask(other, &rulev1.GetRulePublishTaskRequest{Name: task.GetName()})
	require.Equal(t, codes.NotFound, status.Code(err), err)
	foreign := s.actor(t, idgen.NewString(), s.user)
	_, err = s.rules.GetRule(foreign, &rulev1.GetRuleRequest{Name: r.GetName()})
	require.Equal(t, codes.NotFound, status.Code(err), err)
	_, err = s.rules.GetRuleExecution(foreign, &rulev1.GetRuleExecutionRequest{Name: run.GetName()})
	require.Equal(t, codes.NotFound, status.Code(err), err)
	s.iam.revoked.Store(true)
	defer s.iam.revoked.Store(false)
	_, err = s.rules.RunRule(ctx, &rulev1.RunRuleRequest{Name: r.GetName(), InputJson: "{}", RequestId: uuid.NewV4().String()})
	require.Equal(t, codes.PermissionDenied, status.Code(err), err)
}

func (s *stack) revision(t *testing.T, r *rulev1.Rule) {
	ctx := s.ctx(t)
	req := &rulev1.UpdateRuleRequest{
		Rule:       &rulev1.Rule{Name: r.GetName(), DisplayName: "夜间巡检", Etag: r.GetEtag()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	}
	after, err := s.rules.UpdateRule(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "夜间巡检", after.GetDisplayName())
	require.NotEqual(t, r.GetEtag(), after.GetEtag())
	_, err = s.rules.UpdateRule(ctx, req)
	require.Equal(t, codes.Aborted, status.Code(err), err)
	now, err := s.rules.GetRule(ctx, &rulev1.GetRuleRequest{Name: r.GetName()})
	require.NoError(t, err)
	require.Equal(t, after.GetEtag(), now.GetEtag())
	first, err := s.rules.ListRuleComponents(ctx, &rulev1.ListRuleComponentsRequest{PageSize: 2})
	require.NoError(t, err)
	require.Len(t, first.GetRuleComponents(), 2)
	require.NotEmpty(t, first.GetNextPageToken())
	next, err := s.rules.ListRuleComponents(ctx, &rulev1.ListRuleComponentsRequest{PageSize: 2, PageToken: first.GetNextPageToken()})
	require.NoError(t, err)
	require.Len(t, next.GetRuleComponents(), 2)
	require.Equal(t, first.GetTotalSize(), next.GetTotalSize())
	require.NotEqual(t, first.GetRuleComponents(), next.GetRuleComponents())
}
