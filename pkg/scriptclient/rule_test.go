package scriptclient

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func (s *server) BatchTransformRule(_ context.Context, req *scriptv1.BatchTransformRuleRequest) (*scriptv1.BatchTransformRuleResponse, error) {
	return s.rule(req)
}

func (s *server) RunDraftRuleScript(_ context.Context, req *scriptv1.RunDraftRuleScriptRequest) (*scriptv1.RunDraftRuleScriptResponse, error) {
	return s.draftRule(req)
}

func ruleConfig() Config {
	return Config{Pools: map[string]grpcx.ClientConfig{"r0": {Target: "passthrough:///r0", MaxAttempts: 1}}}
}

func ruleRef() RuleScriptRef {
	return RuleScriptRef{TenantID: idgen.New(), RuleID: idgen.New(), VersionID: idgen.New(), NodeID: "node", SourceSHA256: strings.Repeat("a", 64)}
}

func TestRuleRouting(t *testing.T) {
	ref := ruleRef()
	requestID := uuid.New()
	items := []Input{{ID: "A", Data: []byte(`{"x":9}`)}, {ID: "B", Data: []byte(`{"y":true}`)}}
	cfg := ruleConfig()
	cfg.Pools["p0"] = grpcx.ClientConfig{Target: "passthrough:///p0"}
	require.Error(t, cfg.Validate())
	var calls atomic.Int32
	s := &server{rule: func(req *scriptv1.BatchTransformRuleRequest) (*scriptv1.BatchTransformRuleResponse, error) {
		calls.Add(1)
		assert.Equal(t, ref.TenantID.String(), req.GetScript().GetTenantId())
		assert.Equal(t, ref.RuleID.String(), req.GetScript().GetRuleId())
		assert.Equal(t, ref.VersionID.String(), req.GetScript().GetVersionId())
		assert.Equal(t, ref.SourceSHA256, req.GetScript().GetSourceSha256())
		assert.Equal(t, requestID.String(), req.GetRequestId())
		out := echo(req.GetInputs())
		out[0].Data = []byte(`[{"ok":true}]`)
		out[1].Data = nil
		out[1].Status = scriptv1.ScriptOutput_STATUS_EXCEPTION
		return &scriptv1.BatchTransformRuleResponse{Outputs: out}, nil
	}, draftRule: func(req *scriptv1.RunDraftRuleScriptRequest) (*scriptv1.RunDraftRuleScriptResponse, error) {
		assert.Equal(t, ref.RuleID.String(), req.GetRuleId())
		assert.Equal(t, ref.NodeID, req.GetNodeId())
		assert.Equal(t, "draft", req.GetSource())
		return &scriptv1.RunDraftRuleScriptResponse{Output: &scriptv1.ScriptOutput{
			Id: req.GetInput().GetId(), Status: scriptv1.ScriptOutput_STATUS_COMPILE_ERROR,
		}, Duration: durationpb.New(20 * time.Millisecond)}, nil
	}}
	c := fakeClient(t, ruleConfig(), map[string]*server{"r0": s})
	out, err := c.TransformRule(t.Context(), ref, requestID, items)
	require.NoError(t, err)
	require.JSONEq(t, `[{"ok":true}]`, string(out[0].Data))
	require.Equal(t, "B", out[1].ID)
	require.Equal(t, "exception", out[1].Reason)
	require.Equal(t, int32(1), calls.Load())
	draft, err := c.RunDraftRuleScript(t.Context(), ref.TenantID, ref.RuleID, ref.NodeID, "draft", items[0])
	require.NoError(t, err)
	require.Equal(t, scriptv1.ScriptOutput_STATUS_COMPILE_ERROR, draft.Output.Status)
	require.Equal(t, 20*time.Millisecond, draft.Duration)
	_, err = c.Decode(t.Context(), script(), items)
	require.ErrorIs(t, err, ErrInvalidArgument)
	_, err = c.RunDraft(t.Context(), ref.TenantID, ref.RuleID, "draft", draftFunction, items[0])
	require.ErrorIs(t, err, ErrInvalidArgument)
	prod := fakeClient(t, config(), map[string]*server{"p0": {}})
	_, err = prod.TransformRule(t.Context(), ref, requestID, items)
	require.ErrorIs(t, err, ErrInvalidArgument)
	_, err = prod.RunDraftRuleScript(t.Context(), ref.TenantID, ref.RuleID, ref.NodeID, "draft", items[0])
	require.ErrorIs(t, err, ErrInvalidArgument)
}

func TestRuleRejectInvalid(t *testing.T) {
	ref := ruleRef()
	in := Input{ID: "x", Data: []byte("{}")}
	c := fakeClient(t, ruleConfig(), map[string]*server{"r0": {}})
	for _, items := range [][]Input{nil, {in, in}, {{ID: "x", Topic: "topic"}}, input(17)} {
		_, err := c.TransformRule(t.Context(), ref, uuid.Nil, items)
		require.ErrorIs(t, err, ErrInvalidArgument)
	}
	_, err := c.TransformRule(t.Context(), ref, idgen.New(), []Input{in})
	require.ErrorIs(t, err, ErrInvalidArgument)
	for _, bad := range []string{"", strings.Repeat("A", 64), strings.Repeat("f", 65)} {
		ref.SourceSHA256 = bad
		_, err = c.TransformRule(t.Context(), ref, uuid.Nil, []Input{in})
		require.ErrorIs(t, err, ErrInvalidArgument)
	}
	_, err = c.RunDraftRuleScript(t.Context(), ref.TenantID, ref.RuleID, ref.NodeID, "", in)
	require.ErrorIs(t, err, ErrInvalidArgument)
}

func TestRuleResultAndCircuit(t *testing.T) {
	ref := ruleRef()
	in := Input{ID: "x", Data: []byte("{}")}
	var calls atomic.Int32
	s := &server{rule: func(req *scriptv1.BatchTransformRuleRequest) (*scriptv1.BatchTransformRuleResponse, error) {
		calls.Add(1)
		assert.Empty(t, req.GetRequestId())
		out := echo(req.GetInputs())
		if req.GetScript().GetNodeId() == "bad" {
			out[0].Data = []byte("null")
		}
		return &scriptv1.BatchTransformRuleResponse{Outputs: out}, nil
	}, draftRule: func(req *scriptv1.RunDraftRuleScriptRequest) (*scriptv1.RunDraftRuleScriptResponse, error) {
		if req.GetNodeId() == "bad" {
			return &scriptv1.RunDraftRuleScriptResponse{}, nil
		}
		return nil, status.Error(codes.Unavailable, "outage")
	}}
	c := fakeClient(t, ruleConfig(), map[string]*server{"r0": s})
	c.scripts.keys[ScriptRef{TenantID: ref.TenantID, rule: ref}] = &circuit{mode: manual}
	out, err := c.TransformRule(t.Context(), ref, uuid.Nil, []Input{in})
	require.NoError(t, err)
	require.Equal(t, clientOpen, out[0].Reason)
	require.Zero(t, calls.Load())
	for _, change := range []func(*RuleScriptRef){
		func(r *RuleScriptRef) { r.VersionID = idgen.New() },
		func(r *RuleScriptRef) { r.RuleID = idgen.New() },
		func(r *RuleScriptRef) { r.NodeID = "node2" },
		func(r *RuleScriptRef) { r.SourceSHA256 = strings.Repeat("b", 64) },
	} {
		other := ref
		change(&other)
		out, err = c.TransformRule(t.Context(), other, uuid.Nil, []Input{in})
		require.NoError(t, err)
		require.Equal(t, in.Data, out[0].Data)
	}
	require.Equal(t, int32(4), calls.Load())
	ref.NodeID = "bad"
	_, err = c.TransformRule(t.Context(), ref, uuid.Nil, []Input{in})
	require.ErrorIs(t, err, ErrPoolUnavailable)
	for _, id := range []string{"bad", "ok"} {
		_, err = c.RunDraftRuleScript(t.Context(), ref.TenantID, ref.RuleID, id, "draft", in)
		require.ErrorIs(t, err, ErrPoolUnavailable)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = c.RunDraftRuleScript(ctx, ref.TenantID, ref.RuleID, "ok", "draft", in)
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, c.Close(t.Context()))
	_, err = c.RunDraftRuleScript(t.Context(), ref.TenantID, ref.RuleID, "ok", "draft", in)
	require.ErrorIs(t, err, ErrPoolUnavailable)
}

func TestRuleOutputErrorBoundary(t *testing.T) {
	ref := ruleRef()
	in := Input{ID: "x", Data: []byte("{}")}
	for _, tc := range []struct {
		name    string
		state   scriptv1.ScriptOutput_Status
		message string
		valid   bool
	}{
		{"success with message", scriptv1.ScriptOutput_STATUS_OK, "should not escape", false},
		{"oversized", scriptv1.ScriptOutput_STATUS_EXCEPTION, strings.Repeat("x", 257), false},
		{"multibyte", scriptv1.ScriptOutput_STATUS_TIMEOUT, strings.Repeat("测", 86), false},
		{"boundary", scriptv1.ScriptOutput_STATUS_OUTPUT_INVALID, strings.Repeat("x", 256), true},
		{"private text", scriptv1.ScriptOutput_STATUS_EXCEPTION, "should not escape", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			output := func() *scriptv1.ScriptOutput {
				o := &scriptv1.ScriptOutput{Id: in.ID, Status: tc.state, ErrorMessage: tc.message}
				if tc.state == scriptv1.ScriptOutput_STATUS_OK {
					o.Data = []byte("{}")
				}
				return o
			}
			s := &server{rule: func(*scriptv1.BatchTransformRuleRequest) (*scriptv1.BatchTransformRuleResponse, error) {
				return &scriptv1.BatchTransformRuleResponse{Outputs: []*scriptv1.ScriptOutput{output()}}, nil
			}, draftRule: func(*scriptv1.RunDraftRuleScriptRequest) (*scriptv1.RunDraftRuleScriptResponse, error) {
				return &scriptv1.RunDraftRuleScriptResponse{Output: output(), Duration: durationpb.New(time.Millisecond)}, nil
			}}
			c := fakeClient(t, ruleConfig(), map[string]*server{"r0": s})
			got, err := c.TransformRule(t.Context(), ref, uuid.Nil, []Input{in})
			draft, draftErr := c.RunDraftRuleScript(t.Context(), ref.TenantID, ref.RuleID, ref.NodeID, "draft", in)
			require.Len(t, got, 1)
			if !tc.valid {
				require.ErrorIs(t, err, ErrPoolUnavailable)
				require.ErrorIs(t, draftErr, ErrPoolUnavailable)
				require.Empty(t, got[0].ErrorMessage)
				require.Empty(t, got[0].Data)
				require.Empty(t, draft.Output.ErrorMessage)
				return
			}
			require.NoError(t, err)
			require.NoError(t, draftErr)
			require.Equal(t, tc.state.String(), got[0].ErrorMessage)
			require.Equal(t, tc.state.String(), draft.Output.ErrorMessage)
		})
	}
}
