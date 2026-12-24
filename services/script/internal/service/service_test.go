package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/script/internal/biz"
)

type executeFunc func(biz.Batch) ([]biz.Result, error)

func (f executeFunc) Execute(_ context.Context, b biz.Batch) ([]biz.Result, error) {
	return f(b)
}

func ref() *scriptv1.ScriptRef {
	return &scriptv1.ScriptRef{TenantId: "0190f1ce-1234-7000-8000-000000000001", ProductId: "0190f1ce-1234-7000-8000-000000000002", Version: 4}
}

func TestMessages(t *testing.T) {
	c := errorx.NewCatalog()
	RegisterMessages(c)
	errs := map[string]*errorx.Error{}
	for _, e := range []*errorx.Error{biz.ErrTenantBusy, biz.ErrScriptNotFound, biz.ErrCircuitOpen, biz.ErrCompileFailed} {
		errs[e.Reason()] = e.WithMetadata("version", "3")
	}
	for n := range scriptv1.ScriptErrorReason_name {
		if n == 0 {
			continue
		}
		reason := scriptv1.ScriptErrorReason(n)
		err := errs[reason.Reason()]
		require.NotNil(t, err)
		require.EqualValues(t, reason.Code(), err.Code())
		msg := c.Localize(err, errorx.LangEnUS)
		require.NotEqual(t, err.Message(), msg)
		require.NotContains(t, msg, "{version}")
	}
}

func TestPublished(t *testing.T) {
	var captured biz.Batch
	clk := clock.NewFake(time.Unix(3000, 0))
	ctx := t.Context()
	s := New(clk, executeFunc(func(b biz.Batch) ([]biz.Result, error) {
		captured = b
		return []biz.Result{{Status: biz.OK, Data: []byte("out")}, {Status: biz.Exception, Message: "异常"}}, nil
	}))
	inputs := []*scriptv1.ScriptInput{{Id: "a", Data: []byte("{}"), Topic: "topic"}, {Id: "b", Data: []byte(" {} "), Topic: "topic"}}
	req := &scriptv1.DecodeRawRequest{Script: ref(), Inputs: inputs}
	out, err := s.DecodeRaw(ctx, req)
	require.NoError(t, err)
	require.Equal(t, proto.Size(req), captured.Bytes)
	require.Equal(t, clk.Now(), captured.Started)
	require.Equal(t, biz.Decode, captured.Function)
	require.Empty(t, captured.Inputs[0].Topic)
	require.Equal(t, ref().TenantId, captured.Key.TenantID.String())
	require.Equal(t, ref().ProductId, captured.Key.ProductID.String())
	require.Equal(t, int64(4), captured.Key.Version)
	require.Nil(t, captured.Draft)
	require.Len(t, out.Outputs, 2)
	require.Equal(t, "a", out.Outputs[0].Id)
	require.Equal(t, []byte("out"), out.Outputs[0].Data)
	require.Equal(t, "b", out.Outputs[1].Id)
	require.Equal(t, scriptv1.ScriptOutput_STATUS_EXCEPTION, out.Outputs[1].Status)
	require.Equal(t, "异常", out.Outputs[1].ErrorMessage)
	encoded, err := s.EncodeRaw(ctx, &scriptv1.EncodeRawRequest{Script: ref(), Inputs: inputs})
	require.NoError(t, err)
	require.Len(t, encoded.Outputs, 2)
	require.Equal(t, biz.Encode, captured.Function)
	converted, err := s.TransformPayload(ctx, &scriptv1.TransformPayloadRequest{Script: ref(), Inputs: inputs})
	require.NoError(t, err)
	require.Len(t, converted.Outputs, 2)
	require.Equal(t, biz.Transform, captured.Function)
	require.Equal(t, "topic", captured.Inputs[0].Topic)
}

func TestInvalid(t *testing.T) {
	s := New(clock.Real(), executeFunc(func(biz.Batch) ([]biz.Result, error) {
		return nil, biz.ErrCircuitOpen
	}))
	ctx := t.Context()
	check := func(err error, field string) {
		t.Helper()
		e, ok := errors.AsType[*errorx.Error](err)
		require.True(t, ok)
		require.Equal(t, errorx.ReasonInvalidArgument, e.Reason())
		require.NotEmpty(t, e.Metadata()["field."+field])
	}
	x := &scriptv1.ScriptInput{Id: "same"}
	req := &scriptv1.DecodeRawRequest{Script: ref(), Inputs: []*scriptv1.ScriptInput{x, x}}
	_, err := s.DecodeRaw(ctx, req)
	check(err, "inputs[1].id")
	req.Script.ProductId = ""
	_, err = s.DecodeRaw(ctx, req)
	check(err, "script.product_id")
	req.Script = nil
	_, err = s.DecodeRaw(ctx, req)
	check(err, "script.tenant_id")
	for _, raw := range []string{"", "null", "[]", "{", "{\"a\":true} trailing", "{\"bad\":\"\xff\"}"} {
		_, err = s.EncodeRaw(ctx, &scriptv1.EncodeRawRequest{Script: ref(), Inputs: []*scriptv1.ScriptInput{{Id: "a", Data: []byte(raw)}}})
		check(err, "inputs[0].data")
	}
	_, err = s.TransformPayload(ctx, &scriptv1.TransformPayloadRequest{Script: ref(), Inputs: []*scriptv1.ScriptInput{x}})
	check(err, "inputs[0].topic")
	draft := &scriptv1.RunDraftScriptRequest{}
	_, err = s.RunDraftScript(ctx, draft)
	check(err, "tenant_id")
	draft.TenantId, draft.ProductId = ref().TenantId, ref().ProductId
	_, err = s.RunDraftScript(ctx, draft)
	check(err, "script_function")
	draft.ScriptFunction = scriptv1.RunDraftScriptRequest_FUNCTION_PROTOCOL_TO_RAW
	_, err = s.RunDraftScript(ctx, draft)
	check(err, "input.data")
	draft.ScriptFunction = scriptv1.RunDraftScriptRequest_FUNCTION_TRANSFORM_PAYLOAD
	draft.Input = &scriptv1.ScriptInput{Topic: "t"}
	_, err = s.RunDraftScript(ctx, draft)
	require.ErrorIs(t, err, biz.ErrCircuitOpen)
	_, err = s.DecodeRaw(ctx, &scriptv1.DecodeRawRequest{Script: ref(), Inputs: []*scriptv1.ScriptInput{x}})
	require.ErrorIs(t, err, biz.ErrCircuitOpen)
}

func TestPublishedErrors(t *testing.T) {
	inputs := []*scriptv1.ScriptInput{{Id: "1", Topic: "topic", Data: []byte("{}")}}
	for _, expected := range []error{biz.ErrScriptNotFound, biz.ErrCompileFailed, biz.ErrCircuitOpen, biz.ErrTenantBusy, biz.ErrUnavailable, biz.ErrSourceMismatch} {
		s := New(clock.Real(), executeFunc(func(biz.Batch) ([]biz.Result, error) { return nil, expected }))
		_, err := s.DecodeRaw(t.Context(), &scriptv1.DecodeRawRequest{Script: ref(), Inputs: inputs})
		require.ErrorIs(t, err, expected)
		_, err = s.EncodeRaw(t.Context(), &scriptv1.EncodeRawRequest{Script: ref(), Inputs: inputs})
		require.ErrorIs(t, err, expected)
		_, err = s.TransformPayload(t.Context(), &scriptv1.TransformPayloadRequest{Script: ref(), Inputs: inputs})
		require.ErrorIs(t, err, expected)
	}
}

func TestDraft(t *testing.T) {
	s := New(clock.Real(), executeFunc(func(b biz.Batch) ([]biz.Result, error) {
		require.Equal(t, biz.Decode, b.Function)
		require.Zero(t, b.Key.Version)
		require.Equal(t, "source", b.Draft.Code)
		require.Empty(t, b.Inputs[0].Data)
		return []biz.Result{{
			Status: biz.CompileFailed, Message: "缺少入口", Duration: 3 * time.Millisecond,
			Implemented: []biz.Function{biz.Encode, biz.Transform},
		}}, nil
	}))
	out, err := s.RunDraftScript(t.Context(), &scriptv1.RunDraftScriptRequest{
		TenantId: ref().TenantId, ProductId: ref().ProductId,
		Source: "source", Input: &scriptv1.ScriptInput{Id: "check"}, ScriptFunction: scriptv1.RunDraftScriptRequest_FUNCTION_RAW_TO_PROTOCOL,
	})
	require.NoError(t, err)
	require.Equal(t, "check", out.Output.Id)
	require.Equal(t, scriptv1.ScriptOutput_STATUS_COMPILE_ERROR, out.Output.Status)
	require.Equal(t, []scriptv1.RunDraftScriptRequest_Function{
		scriptv1.RunDraftScriptRequest_FUNCTION_PROTOCOL_TO_RAW,
		scriptv1.RunDraftScriptRequest_FUNCTION_TRANSFORM_PAYLOAD,
	}, out.ImplementedFunctions)
	require.Equal(t, 3*time.Millisecond, out.Duration.AsDuration())
}
