package service

import (
	"context"
	"encoding/hex"
	"strings"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
)

func TestRuntimeUnavailableReason(t *testing.T) {
	reason := rulev1.RuleErrorReason_RULE_ERROR_REASON_RULE_RUNTIME_UNAVAILABLE
	require.Equal(t, reason.Reason(), errorx.ReasonOf(catalog.ErrRuntimeUnavailable))
	require.EqualValues(t, reason.Code(), errorx.CodeOf(catalog.ErrRuntimeUnavailable))
}

func advancedGraph() *rulev1.AdvancedRuleDefinition {
	return &rulev1.AdvancedRuleDefinition{
		FormatVersion: 2, EntryId: "end", RequiredCapabilities: []string{re.RuntimeV2},
		Trigger: &rulev1.RuleTrigger{Source: &rulev1.RuleTrigger_Manual{Manual: &emptypb.Empty{}}},
		Nodes: []*rulev1.RuleNode{{
			Id: "end", Version: 1, Config: &rulev1.RuleNode_Stop{Stop: &rulev1.RuleStop{Reason: "done"}},
		}},
	}
}

func legacyGraph() *rulev1.RuleDefinition {
	v := advancedGraph()
	return &rulev1.RuleDefinition{FormatVersion: 1, EntryId: v.EntryId, Trigger: v.Trigger, Nodes: v.Nodes}
}

func TestRuleDefinitionReadback(t *testing.T) {
	input := &rulev1.Rule{Definition: legacyGraph(), AdvancedDefinition: advancedGraph()}
	require.Error(t, protovalidate.Validate(input))
	_, err := draft(input)
	require.Error(t, err)
	input.Definition = nil
	require.NoError(t, protovalidate.Validate(input))
	d, err := draft(input)
	require.NoError(t, err)
	input.AdvancedDefinition.RequiredCapabilities[0] = "modified"
	require.Equal(t, []string{re.RuntimeV2}, d.RequiredCapabilities)
	require.Equal(t, 2, d.Definition.FormatVersion)
	revision := catalog.Version{ID: trialBase, RuleID: trialRule, Spec: catalog.Spec{Draft: d}}
	msg, err := version(revision, nil)
	require.NoError(t, err)
	require.Nil(t, msg.Definition)
	require.True(t, proto.Equal(advancedGraph(), msg.AdvancedDefinition))
	want := re.CapabilityDigest(d.RequiredCapabilities)
	require.Equal(t, hex.EncodeToString(want[:]), msg.CapabilityDigest)
	legacy, err := draft(&rulev1.Rule{Definition: legacyGraph()})
	require.NoError(t, err)
	rule, err := ruleMessage(catalog.Rule{Draft: legacy}, nil)
	require.NoError(t, err)
	require.True(t, proto.Equal(legacyGraph(), rule.Definition))
	require.Nil(t, rule.AdvancedDefinition)
	require.Empty(t, rule.CapabilityDigest)
	empty, err := draft(&rulev1.Rule{})
	require.NoError(t, err)
	require.Zero(t, empty)
	for _, bad := range []catalog.Draft{
		{Definition: d.Definition, Raw: d.Raw},
		{Definition: d.Definition, RequiredCapabilities: d.RequiredCapabilities},
		{Definition: d.Definition, RequiredCapabilities: d.RequiredCapabilities, Raw: legacy.Raw},
		{Definition: legacy.Definition, Raw: d.Raw},
		{Definition: legacy.Definition, Raw: legacy.Raw, RequiredCapabilities: d.RequiredCapabilities},
		{Definition: re.Definition{FormatVersion: 3}},
	} {
		_, err = ruleMessage(catalog.Rule{Draft: bad}, nil)
		require.ErrorIs(t, err, catalog.ErrIncomplete)
	}
}

type ruleDraftStore struct {
	catalog.Store
	rule   catalog.Rule
	writes int
}

func (*ruleDraftStore) Ensure(context.Context, string) error { return nil }

func (*ruleDraftStore) InTx(ctx context.Context, tenant string, fn func(context.Context) error) error {
	if tenant != trialTenant {
		return catalog.ErrDenied
	}
	return fn(ctx)
}

func (*ruleDraftStore) Protect(context.Context, string, string, []catalog.Script) ([]catalog.Protected, error) {
	return nil, nil
}

func (*ruleDraftStore) SaveScripts(context.Context, catalog.Rule, []catalog.Protected) error {
	return nil
}

func (*ruleDraftStore) Audit(context.Context, catalog.Change, string) error { return nil }

func (s *ruleDraftStore) SaveRule(_ context.Context, rule catalog.Rule, _ bool, _ int64) error {
	s.rule = rule
	s.writes++
	return nil
}

func (s *ruleDraftStore) Rules(_ context.Context, q catalog.Query) ([]catalog.Rule, error) {
	if s.rule.TenantID != q.TenantID || q.ID != s.rule.ID {
		return nil, nil
	}
	return []catalog.Rule{s.rule}, nil
}

func (*trialAccess) TenantLimit(context.Context, string, string) (int64, error) { return 100, nil }

func TestAdvancedDraftRPC(t *testing.T) {
	ctx, s, _, access := trialService(t)
	req := &rulev1.CreateRuleRequest{Rule: &rulev1.Rule{
		DisplayName: "测试", Kind: rulev1.Rule_KIND_SCENE, AdvancedDefinition: advancedGraph(),
	}}
	_, err := s.CreateRule(ctx, req)
	require.ErrorIs(t, err, catalog.ErrDenied)
	db := new(ruleDraftStore)
	s.Catalog = catalog.NewWithRuntime(db, access, s.Clock, "unit", nil, re.Runtime{Advanced: true})
	got, err := s.CreateRule(ctx, req)
	require.NoError(t, err)
	require.Nil(t, got.Definition)
	require.True(t, proto.Equal(req.Rule.AdvancedDefinition, got.AdvancedDefinition))
	require.Len(t, got.CapabilityDigest, 64)
	read, err := s.GetRule(ctx, &rulev1.GetRuleRequest{Name: got.Name})
	require.NoError(t, err)
	require.True(t, proto.Equal(got, read))
	wrong := principal.WithPrincipal(ctx, &principal.Principal{
		Type: principal.TypeUser, TenantID: trialDevice, ID: trialUser, DataScope: principal.ScopeAll,
	})
	_, err = s.GetRule(wrong, &rulev1.GetRuleRequest{Name: got.Name})
	require.ErrorIs(t, err, catalog.ErrMissing)
	_, err = s.GetRule(t.Context(), &rulev1.GetRuleRequest{Name: got.Name})
	require.ErrorIs(t, err, catalog.ErrDenied)
	rejectAdvancedChanges(ctx, t, s, got)
	require.Equal(t, 1, db.writes)
	change := &rulev1.UpdateRuleRequest{
		Rule:       &rulev1.Rule{Name: got.Name, AdvancedDefinition: advancedGraph()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"advanced_definition"}},
	}
	change.Rule.AdvancedDefinition.Nodes[0].GetStop().Reason = "changed"
	match := metadata.NewIncomingContext(ctx, metadata.Pairs("if-match", got.Etag))
	updated, err := s.UpdateRule(match, change)
	require.NoError(t, err)
	require.True(t, proto.Equal(change.Rule.AdvancedDefinition, updated.AdvancedDefinition))
	require.Nil(t, updated.Definition)
	require.Equal(t, got.DisplayName, updated.DisplayName)
	_, err = s.UpdateRule(match, change)
	require.ErrorIs(t, err, catalog.ErrConflict)
	require.Equal(t, 2, db.writes)
}

func rejectAdvancedChanges(ctx context.Context, t *testing.T, s *Service, current *rulev1.Rule) {
	t.Helper()
	for _, edit := range []func(*rulev1.UpdateRuleRequest){
		func(q *rulev1.UpdateRuleRequest) { q.Rule.Etag = "" },
		func(q *rulev1.UpdateRuleRequest) { q.Rule.Etag = "*" },
		func(q *rulev1.UpdateRuleRequest) { q.Rule.Etag = "2" },
		func(q *rulev1.UpdateRuleRequest) { q.Rule.Definition = legacyGraph() },
		func(q *rulev1.UpdateRuleRequest) { q.Rule.AdvancedDefinition = nil },
		func(q *rulev1.UpdateRuleRequest) { q.Rule.AdvancedDefinition.FormatVersion = 1 },
		func(q *rulev1.UpdateRuleRequest) { q.UpdateMask.Paths = []string{"*"} },
		func(q *rulev1.UpdateRuleRequest) { q.UpdateMask = nil },
		func(q *rulev1.UpdateRuleRequest) { q.UpdateMask.Paths = []string{"advanced_definition.nodes"} },
		func(q *rulev1.UpdateRuleRequest) {
			q.Rule.Definition, q.Rule.AdvancedDefinition = legacyGraph(), nil
			q.UpdateMask.Paths = []string{"definition"}
		},
		func(q *rulev1.UpdateRuleRequest) {
			q.Rule.DisplayName, q.Rule.AdvancedDefinition = "rename", nil
			q.UpdateMask.Paths = []string{"display_name"}
		},
		func(q *rulev1.UpdateRuleRequest) { q.Rule.ProtoReflect().SetUnknown([]byte{0xf8, 0x07, 1}) },
		func(q *rulev1.UpdateRuleRequest) {
			q.Rule.AdvancedDefinition.Nodes[0].ProtoReflect().SetUnknown([]byte{0xf8, 0x07, 1})
		},
	} {
		q := &rulev1.UpdateRuleRequest{
			Rule:       &rulev1.Rule{Name: current.Name, Etag: current.Etag, AdvancedDefinition: advancedGraph()},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"advanced_definition"}},
		}
		edit(q)
		_, err := s.UpdateRule(ctx, q)
		require.Error(t, err)
	}
}

func TestUpgradeRuleDraft(t *testing.T) {
	current := &rulev1.Rule{Definition: legacyGraph(), Revision: 3}
	request := &rulev1.UpdateRuleRequest{
		Rule: &rulev1.Rule{DisplayName: "rename"}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	}
	_, err := patchRule(current, request, 3)
	require.NoError(t, err)
	require.True(t, proto.Equal(legacyGraph(), current.Definition))
	request.Rule.AdvancedDefinition = advancedGraph()
	_, err = patchRule(current, request, 3)
	require.Error(t, err)
	request.UpdateMask.Paths = []string{"advanced_definition"}
	_, err = patchRule(current, request, 3)
	require.NoError(t, err)
	require.Nil(t, current.Definition)
	require.True(t, proto.Equal(advancedGraph(), current.AdvancedDefinition))
}

func TestCapabilityConfirmation(t *testing.T) {
	ctx, s, _, _ := trialService(t)
	sum := re.CapabilityDigest([]string{re.RuntimeV2})
	digest := hex.EncodeToString(sum[:])
	preview := strings.Repeat("f", 64)
	for _, msg := range []publishInput{
		&rulev1.PreviewRuleRequest{Name: trialResource, CapabilityDigest: digest},
		&rulev1.PublishRuleRequest{Name: trialResource, PreviewDigest: preview, CapabilityDigest: digest},
		&rulev1.EnableRuleRequest{Name: trialResource, CapabilityDigest: digest},
		&rulev1.RollbackRuleRequest{
			Name: trialResource, Version: trialVersionPrefix + trialBase, PreviewDigest: preview, CapabilityDigest: digest,
		},
	} {
		p, err := s.publication(ctx, msg, "PUBLISH")
		require.NoError(t, err)
		require.Equal(t, sum, p.CapabilityDigest)
	}
	for _, bad := range []string{"abc", strings.ToUpper(digest), strings.Repeat("x", 64)} {
		_, err := s.publication(ctx, &rulev1.PreviewRuleRequest{Name: trialResource, CapabilityDigest: bad}, "PUBLISH")
		require.Error(t, err)
	}
	p, err := s.publication(ctx, &rulev1.PreviewRuleRequest{Name: trialResource}, "PUBLISH")
	require.NoError(t, err)
	require.Zero(t, p.CapabilityDigest)
}
