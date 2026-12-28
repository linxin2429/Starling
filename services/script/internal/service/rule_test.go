package service

import (
	"strings"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/script/internal/biz"
)

func ruleRequest() *scriptv1.BatchTransformRuleRequest {
	return &scriptv1.BatchTransformRuleRequest{
		Script: &scriptv1.RuleScriptRef{
			TenantId: ref().GetTenantId(), RuleId: ref().GetProductId(), VersionId: idgen.NewString(),
			NodeId: "sensor", SourceSha256: strings.Repeat("a", 64),
		},
		Inputs: []*scriptv1.ScriptInput{{Id: "in", Data: []byte(`{"data":1}`)}}, RequestId: uuid.NewString(),
	}
}

func TestTransformRule(t *testing.T) {
	clk := clock.NewFake(time.Unix(10, 0))
	req := ruleRequest()
	req.Inputs = append(req.Inputs, &scriptv1.ScriptInput{Id: "bad", Data: []byte("null")},
		&scriptv1.ScriptInput{Id: "invalid", Data: []byte("{}")}, &scriptv1.ScriptInput{Id: "timeout", Data: []byte("{}")})
	require.NoError(t, protovalidate.Validate(req))
	s := New(clk, executeFunc(func(b biz.Batch) ([]biz.Result, error) {
		require.Equal(t, biz.RuleTransform, b.Function)
		require.Equal(t, clk.Now(), b.Started)
		require.Nil(t, b.Draft)
		require.Equal(t, proto.Size(req), b.Bytes)
		require.Equal(t, req.GetScript().GetVersionId(), b.Key.VersionID.String())
		require.Equal(t, req.GetScript().GetRuleId(), b.Key.RuleID.String())
		require.Equal(t, req.GetScript().GetTenantId(), b.Key.TenantID.String())
		require.Equal(t, req.GetScript().GetNodeId(), b.Key.NodeID)
		require.Equal(t, byte(0xaa), b.Key.SourceSHA256[0])
		require.Len(t, b.Inputs, 3)
		return []biz.Result{
			{Status: biz.OK, Data: []byte(`[1,2]`)},
			{Status: biz.OK, Data: []byte("1")},
			{Status: biz.Timeout, Data: []byte("secret")},
		}, nil
	}))
	res, err := s.BatchTransformRule(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, res.Outputs, 4)
	for i, status := range []scriptv1.ScriptOutput_Status{
		scriptv1.ScriptOutput_STATUS_OK, scriptv1.ScriptOutput_STATUS_EXCEPTION,
		scriptv1.ScriptOutput_STATUS_OUTPUT_INVALID, scriptv1.ScriptOutput_STATUS_TIMEOUT,
	} {
		require.Equal(t, status, res.Outputs[i].GetStatus())
		require.Equal(t, req.Inputs[i].GetId(), res.Outputs[i].GetId())
		if i == 0 {
			require.JSONEq(t, `[1,2]`, string(res.Outputs[i].GetData()))
		} else {
			require.Empty(t, res.Outputs[i].GetData())
		}
	}
}

func TestRuleRejections(t *testing.T) {
	s := New(clock.Real(), executeFunc(func(biz.Batch) ([]biz.Result, error) { return nil, biz.ErrCircuitOpen }))
	for _, change := range []func(*scriptv1.BatchTransformRuleRequest){
		func(q *scriptv1.BatchTransformRuleRequest) { q.Script.TenantId = "" },
		func(q *scriptv1.BatchTransformRuleRequest) { q.Script.RuleId = uuid.Nil.String() },
		func(q *scriptv1.BatchTransformRuleRequest) { q.Script.VersionId = "x" },
		func(q *scriptv1.BatchTransformRuleRequest) { q.Script.NodeId = "A" },
		func(q *scriptv1.BatchTransformRuleRequest) { q.Script.SourceSha256 = "abc" },
		func(q *scriptv1.BatchTransformRuleRequest) { q.Script.SourceSha256 = strings.Repeat("A", 64) },
		func(q *scriptv1.BatchTransformRuleRequest) { q.Script.SourceSha256 = strings.Repeat("z", 64) },
		func(q *scriptv1.BatchTransformRuleRequest) { q.RequestId = idgen.NewString() },
		func(q *scriptv1.BatchTransformRuleRequest) { q.Inputs = nil },
		func(q *scriptv1.BatchTransformRuleRequest) { q.Inputs = make([]*scriptv1.ScriptInput, 17) },
		func(q *scriptv1.BatchTransformRuleRequest) { q.Inputs = append(q.Inputs, q.Inputs[0]) },
		func(q *scriptv1.BatchTransformRuleRequest) { q.Inputs[0].Topic = "not-allowed" },
		func(q *scriptv1.BatchTransformRuleRequest) { q.Inputs[0].Data = make([]byte, biz.MaxPayload+1) },
		func(q *scriptv1.BatchTransformRuleRequest) {
			for i := range 15 {
				q.Inputs = append(q.Inputs, &scriptv1.ScriptInput{Id: string(rune('a' + i)), Data: make([]byte, biz.MaxPayload)})
			}
		},
	} {
		q := ruleRequest()
		change(q)
		_, err := s.BatchTransformRule(t.Context(), q)
		require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument), err)
	}
	_, err := s.BatchTransformRule(t.Context(), ruleRequest())
	require.ErrorIs(t, err, biz.ErrCircuitOpen)
}

func TestDraftRule(t *testing.T) {
	r := ruleRequest()
	req := &scriptv1.RunDraftRuleScriptRequest{TenantId: r.Script.TenantId, RuleId: r.Script.RuleId, NodeId: r.Script.NodeId, Source: "draft", Input: r.Inputs[0]}
	require.NoError(t, protovalidate.Validate(req))
	s := New(clock.Real(), executeFunc(func(b biz.Batch) ([]biz.Result, error) {
		require.True(t, b.Key.ValidRule(true))
		require.Equal(t, "draft", b.Draft.Code)
		return []biz.Result{{Status: biz.CompileFailed, Duration: time.Millisecond}}, nil
	}))
	res, err := s.RunDraftRuleScript(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, scriptv1.ScriptOutput_STATUS_COMPILE_ERROR, res.GetOutput().GetStatus())
	require.Equal(t, time.Millisecond, res.GetDuration().AsDuration())
	req.Input.Data = []byte("[]")
	res, err = s.RunDraftRuleScript(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, scriptv1.ScriptOutput_STATUS_EXCEPTION, res.GetOutput().GetStatus())
	req.Input.Topic = "invalid"
	require.Error(t, protovalidate.Validate(req))
	_, err = s.RunDraftRuleScript(t.Context(), req)
	require.ErrorIs(t, err, biz.ErrInvalidInput)
	req.Source = ""
	_, err = s.RunDraftRuleScript(t.Context(), req)
	require.Error(t, err)
}
