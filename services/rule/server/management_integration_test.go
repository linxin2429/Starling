//go:build integration

package server

import (
	"testing"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/clock"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
)

func TestRuleService(t *testing.T) {
	s := newStack(t)
	t.Run("publish", s.manual)
	t.Run("managed", s.managed)
	t.Run("webhook", s.webhook)
	t.Run("diagnostics", s.diagnostics)
	t.Run("draft", s.removeDraft)
}

func (s *stack) manual(t *testing.T) {
	ctx := s.ctx(t)
	def := new(rulev1.RuleDefinition)
	require.NoError(t, protojson.Unmarshal([]byte(`{
 "formatVersion":1,"trigger":{"manual":{}},"entryId":"done",
 "nodes":[{"id":"done","version":1,"stop":{"reason":"ok"}}]
 }`), def))
	req := &rulev1.CreateRuleRequest{
		Rule:      &rulev1.Rule{DisplayName: "巡检", Definition: def, Kind: rulev1.Rule_KIND_SCENE},
		RequestId: uuid.NewV4().String(),
	}
	r, err := s.rules.CreateRule(ctx, req)
	require.NoError(t, err)
	require.NotEmpty(t, r.GetName())

	again, err := s.rules.CreateRule(ctx, req)
	require.NoError(t, err)
	require.Equal(t, r.GetName(), again.GetName())
	b, err := s.rules.CreateRuleBinding(ctx, &rulev1.CreateRuleBindingRequest{
		Parent: r.GetName(), RequestId: uuid.NewV4().String(), RuleBinding: &rulev1.RuleBinding{DisplayName: "值班"},
	})
	require.NoError(t, err)
	require.NotEmpty(t, b.GetName())
	valid, err := s.rules.ValidateRule(ctx, &rulev1.ValidateRuleRequest{Name: r.GetName(), Etag: r.GetEtag()})
	require.NoError(t, err)
	require.True(t, valid.GetValid(), valid.GetDiagnostics())
	prev, err := s.rules.PreviewRule(ctx, &rulev1.PreviewRuleRequest{Name: r.GetName(), Etag: r.GetEtag()})
	require.NoError(t, err)
	require.True(t, prev.GetValid(), prev.GetDiagnostics())
	post := &rulev1.PublishRuleRequest{
		Name:          r.GetName(),
		Etag:          r.GetEtag(),
		PreviewDigest: prev.GetPreviewDigest(),
		Reason:        "上线巡检",
		RequestId:     uuid.NewV4().String(),
	}
	task, err := s.rules.PublishRule(ctx, post)
	require.NoError(t, err)
	same, err := s.rules.PublishRule(ctx, post)
	require.NoError(t, err)
	require.Equal(t, task.GetName(), same.GetName())
	task = s.waitTask(t, task)
	trigger := &rulev1.RunRuleRequest{
		Name: r.GetName(), Binding: b.GetName(), InputJson: "{}", RequestId: uuid.NewV4().String(),
	}
	run, err := s.rules.RunRule(ctx, trigger)
	require.NoError(t, err)
	require.NotEmpty(t, run.GetName())
	require.Equal(t, task.GetVersion(), run.GetVersion())
	require.Equal(t, "SUCCEEDED", run.GetStatus())
	repeat, err := s.rules.RunRule(ctx, trigger)
	require.NoError(t, err)
	require.Equal(t, run.GetName(), repeat.GetName())
	t.Run("history", func(t *testing.T) { s.history(t, r, b, task) })
	t.Run("visibility", func(t *testing.T) { s.visibility(t, r, task, run) })
	t.Run("revision", func(t *testing.T) { s.revision(t, r) })
	t.Run("mixed", func(t *testing.T) { s.mixed(t, r.GetName(), b.GetName()) })
}

func (s *stack) waitTask(t *testing.T, task *rulev1.RulePublishTask) *rulev1.RulePublishTask {
	t.Helper()
	ctx := s.ctx(t)
	request := &rulev1.GetRulePublishTaskRequest{Name: task.GetName()}
	var out *rulev1.RulePublishTask
	require.Eventually(t, func() bool {
		var err error
		out, err = s.rules.GetRulePublishTask(ctx, request)
		return err == nil && (out.GetState() == rulev1.RulePublishTask_STATE_FAILED ||
			out.GetState() == rulev1.RulePublishTask_STATE_SUCCEEDED && !clock.Real().Now().Before(out.GetEffectiveTime().AsTime()))
	}, 14*time.Second, 100*time.Millisecond)
	require.Equal(t, rulev1.RulePublishTask_STATE_SUCCEEDED, out.GetState(), out.GetError())
	return out
}
