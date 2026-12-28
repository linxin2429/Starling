//go:build integration

package server

import (
	"context"
	"testing"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

func (s *stack) appActor(t *testing.T, id, key string) context.Context {
	t.Helper()
	return signed(t, s.gateway, &principal.Principal{
		Type:         principal.TypeApp,
		Roles:        []string{"operator"},
		ID:           id,
		TenantID:     s.tenant,
		Scopes:       []string{"rule:rule:triggerWebhook"},
		AccessKeyRef: key,
		AppRevision:  1,
		DataScope:    principal.ScopeAll,
		PermVersion:  1,
	})
}

func (s *stack) publish(t *testing.T, r *rulev1.Rule) *rulev1.RulePublishTask {
	t.Helper()
	prev, err := s.rules.PreviewRule(s.ctx(t), &rulev1.PreviewRuleRequest{Name: r.GetName(), Etag: r.GetEtag()})
	require.NoError(t, err)
	require.True(t, prev.GetValid(), prev.GetDiagnostics())
	task, err := s.rules.PublishRule(s.ctx(t), &rulev1.PublishRuleRequest{
		Name: r.GetName(), Etag: r.GetEtag(), PreviewDigest: prev.GetPreviewDigest(), RequestId: uuid.NewV4().String(),
		Reason: "开放受控入口",
	})
	require.NoError(t, err)
	return s.waitTask(t, task)
}

func (s *stack) webhook(t *testing.T) {
	ctx := s.ctx(t)
	def := new(rulev1.RuleDefinition)
	require.NoError(t, protojson.Unmarshal([]byte(`{
 "formatVersion":1,"trigger":{"webhook":{}},"entryId":"done",
 "reads":[{"alias":"seq","type":"TYPE_INT","point":{"propertyId":"seq"}}],
 "nodes":[{"id":"done","version":1,"stop":{"reason":"ok"}}]
 }`), def))
	r, err := s.rules.CreateRule(ctx, &rulev1.CreateRuleRequest{
		Rule:      &rulev1.Rule{DisplayName: "应用上报", Kind: rulev1.Rule_KIND_SCENE, Definition: def},
		RequestId: uuid.NewV4().String(),
	})
	require.NoError(t, err)
	app, key := idgen.NewString(), idgen.NewString()
	_, err = s.rules.CreateRuleBinding(ctx, &rulev1.CreateRuleBindingRequest{
		Parent: r.GetName(), RequestId: uuid.NewV4().String(),
		RuleBinding: &rulev1.RuleBinding{DisplayName: "签名入口", AppIds: []string{app}},
	})
	require.NoError(t, err)
	s.publish(t, r)

	trigger := &rulev1.TriggerRuleWebhookRequest{
		Name:          r.GetName(),
		SourceEventId: uuid.NewV4().String(),
		RequestId:     uuid.NewV4().String(),
		InputJson:     `{"seq":1}`,
	}
	send := func() string {
		result, err := s.rules.TriggerRuleWebhook(s.appActor(t, app, key), trigger)
		require.NoError(t, err)
		require.NotEmpty(t, result.GetExecutionId())
		return result.GetExecutionId()
	}
	execution := send()
	def.Reads[0].Alias = "updated"
	def.Reads[0].GetPoint().PropertyId = "updated"
	after, err := s.rules.UpdateRule(ctx, &rulev1.UpdateRuleRequest{
		Rule:       &rulev1.Rule{Name: r.GetName(), Etag: r.GetEtag(), Definition: def},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"definition"}},
	})
	require.NoError(t, err)
	s.publish(t, after)
	trigger.RequestId = uuid.NewV4().String()
	require.Equal(t, execution, send())
	_, err = s.rules.TriggerRuleWebhook(s.appActor(t, app, idgen.NewString()), trigger)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	trigger.RequestId = uuid.NewV4().String()
	trigger.InputJson = `{"updated":2}`
	_, err = s.rules.TriggerRuleWebhook(s.appActor(t, app, key), trigger)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	trigger.SourceEventId = uuid.NewV4().String()
	require.NotEqual(t, execution, send())
	trigger.RequestId = uuid.NewV4().String()
	trigger.SourceEventId = uuid.NewV4().String()
	trigger.InputJson = `{"updated":3,"tenant_id":"forged"}`
	_, err = s.rules.TriggerRuleWebhook(s.appActor(t, app, key), trigger)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
