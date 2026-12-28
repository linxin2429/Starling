//go:build integration

package server

import (
	"testing"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func (s *stack) probeRule(t *testing.T) (*rulev1.Rule, *rulev1.RuleBinding) {
	t.Helper()
	ctx := s.ctx(t)
	def := new(rulev1.RuleDefinition)
	require.NoError(t, protojson.Unmarshal([]byte(`{
 "formatVersion":1,"trigger":{"manual":{}},"entryId":"check",
 "reads":[{"alias":"temp","type":"TYPE_DOUBLE","point":{"propertyId":"temperature"}}],
 "nodes":[
 {"id":"check","version":1,"branch":{"mode":"MODE_FIRST","cases":[{"id":"hot","when":"obs.temp > 6.0","next":"yes"}],"otherwise":"no"}},
 {"id":"yes","version":1,"stop":{"reason":"hot"}},
 {"id":"no","version":1,"stop":{"reason":"cold"}}
 ]
 }`), def))
	r, err := s.rules.CreateRule(
		ctx,
		&rulev1.CreateRuleRequest{
			Rule:      &rulev1.Rule{DisplayName: "定点巡检", Kind: rulev1.Rule_KIND_SCENE, Definition: def},
			RequestId: uuid.NewV4().String(),
		},
	)
	require.NoError(t, err)
	b, err := s.rules.CreateRuleBinding(ctx, &rulev1.CreateRuleBindingRequest{
		Parent:    r.GetName(),
		RequestId: uuid.NewV4().String(),
		RuleBinding: &rulev1.RuleBinding{
			DisplayName: "冷柜",
			Product:     "products/" + s.product,
			Devices:     []string{"devices/" + s.device},
		},
	})
	require.NoError(t, err)
	return r, b
}

func (s *stack) diagnostics(t *testing.T) {
	r, b := s.probeRule(t)
	task := s.publish(t, r)
	ctx := s.ctx(t)
	start := &rulev1.CreateRuleDiagnosticRequest{
		Parent:    r.GetName(),
		RequestId: uuid.NewV4().String(),
		RuleDiagnostic: &rulev1.RuleDiagnostic{
			Binding: b.GetName(), Version: task.GetVersion(), Device: "devices/" + s.device, Limit: 1,
		},
	}
	session, err := s.rules.CreateRuleDiagnostic(ctx, start)
	require.NoError(t, err)
	duplicate, err := s.rules.CreateRuleDiagnostic(ctx, start)
	require.NoError(t, err)
	require.Equal(t, session.GetName(), duplicate.GetName())
	for _, body := range []string{`{"temperature":8.5}`, `{"temperature":4.5}`} {
		_, err := s.rules.RunRule(
			ctx,
			&rulev1.RunRuleRequest{
				Name:      r.GetName(),
				Binding:   b.GetName(),
				InputJson: body,
				RequestId: uuid.NewV4().String(),
			},
		)
		require.NoError(t, err)
	}
	get := &rulev1.GetRuleDiagnosticRequest{Name: session.GetName()}
	d, err := s.rules.GetRuleDiagnostic(ctx, get)
	require.NoError(t, err)
	require.Len(t, d.GetTraces(), 1)
	require.Equal(t, "TRUE", d.GetTraces()[0].GetState())
	require.Equal(t, "check/hot", d.GetTraces()[0].GetPath())
	require.NotContains(t, d.String(), "8.5")
	page, err := s.rules.ListRuleDiagnostics(ctx, &rulev1.ListRuleDiagnosticsRequest{Parent: r.GetName()})
	require.NoError(t, err)
	require.EqualValues(t, 1, page.GetTotalSize())
	require.Empty(t, page.GetRuleDiagnostics()[0].GetTraces())
	_, err = s.rules.GetRuleDiagnostic(s.actor(t, idgen.NewString(), s.user), get)
	require.Equal(t, codes.NotFound, status.Code(err))
	waits, err := s.rules.ListRuleWaits(ctx, &rulev1.ListRuleWaitsRequest{Parent: b.GetName()})
	require.NoError(t, err)
	require.Empty(t, waits.GetRuleWaits())
	_, err = s.rules.DeleteRuleDiagnostic(
		ctx,
		&rulev1.DeleteRuleDiagnosticRequest{Name: session.GetName(), RequestId: uuid.NewV4().String()},
	)
	require.NoError(t, err)
	_, err = s.rules.GetRuleDiagnostic(ctx, get)
	require.Equal(t, codes.NotFound, status.Code(err))
	_, err = s.rules.DeleteRuleBinding(
		ctx,
		&rulev1.DeleteRuleBindingRequest{Name: b.GetName(), Etag: b.GetEtag(), RequestId: uuid.NewV4().String()},
	)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func (s *stack) removeDraft(t *testing.T) {
	r, b := s.probeRule(t)
	ctx := s.ctx(t)
	update := &rulev1.UpdateRuleBindingRequest{
		RuleBinding: &rulev1.RuleBinding{Name: b.GetName(), Etag: b.GetEtag(), DisplayName: "仓库巡检"},
		UpdateMask:  &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	}
	edited, err := s.rules.UpdateRuleBinding(ctx, update)
	require.NoError(t, err)
	require.NotEqual(t, b.GetEtag(), edited.GetEtag())
	require.Equal(t, b.GetDevices(), edited.GetDevices())
	require.Equal(t, "仓库巡检", edited.GetDisplayName())
	_, err = s.rules.UpdateRuleBinding(ctx, update)
	require.Error(t, err)
	_, err = s.rules.DeleteRuleBinding(
		ctx,
		&rulev1.DeleteRuleBindingRequest{Name: b.GetName(), Etag: edited.GetEtag(), RequestId: uuid.NewV4().String()},
	)
	require.NoError(t, err)
	_, err = s.rules.GetRuleBinding(ctx, &rulev1.GetRuleBindingRequest{Name: b.GetName()})
	require.Equal(t, codes.NotFound, status.Code(err))
	_, err = s.rules.DeleteRule(
		ctx,
		&rulev1.DeleteRuleRequest{Name: r.GetName(), Etag: r.GetEtag(), RequestId: uuid.NewV4().String()},
	)
	require.NoError(t, err)
	_, err = s.rules.GetRule(ctx, &rulev1.GetRuleRequest{Name: r.GetName()})
	require.Equal(t, codes.NotFound, status.Code(err))
	tasks, err := s.rules.ListRuleRecomputeTasks(ctx, &rulev1.ListRuleRecomputeTasksRequest{})
	require.NoError(t, err)
	require.Zero(t, tasks.GetTotalSize())
}
