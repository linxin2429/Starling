package frame

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/script/internal/biz"
)

func roundtrip(t *testing.T, f Frame) Frame {
	t.Helper()
	var wire bytes.Buffer
	require.NoError(t, f.Write(&wire))
	result, err := Read(&wire)
	require.NoError(t, err)
	require.Equal(t, f, result)
	return result
}

func TestRoundtrip(t *testing.T) {
	roundtrip(t, Frame{Kind: Ready, Body: []byte("v1")})
	for _, key := range []*biz.Key{nil, {TenantID: uuid.UUID{1}, ProductID: uuid.UUID{2}, Version: 4}} {
		input := biz.Source{Code: "var abc=1"}
		id, src, err := roundtrip(t, NewLoad(key, input)).Source()
		require.NoError(t, err)
		assert.Equal(t, input.Code, src)
		if key != nil {
			assert.Equal(t, byte(1), id[0])
			assert.Equal(t, byte(2), id[16])
			assert.Equal(t, byte(4), id[39])
		} else {
			assert.Empty(t, id)
		}
	}
	for _, input := range []biz.Input{{Topic: "a/b", Data: []byte{}}, {Topic: "a", Data: make([]byte, biz.MaxPayload)}} {
		fn, got, err := roundtrip(t, NewRun(biz.Transform, input)).Input()
		require.NoError(t, err)
		assert.Equal(t, biz.Transform, fn)
		assert.Equal(t, input, got)
	}
	tm := Timing{2 * time.Millisecond, time.Millisecond}
	for _, message := range []string{"", "语法错误"} {
		got, result, err := roundtrip(t, NewLoaded(tm, message)).Response(Loaded)
		require.NoError(t, err)
		assert.Equal(t, tm, got)
		assert.Equal(t, message, result.Message)
	}
	for _, res := range []biz.Result{
		{Status: biz.OK, Data: []byte("ab"), Implemented: []biz.Function{biz.Decode, biz.Transform}},
		{Status: biz.OutputInvalid, Message: "非法", Reason: biz.ReasonInvalid},
		{Status: biz.CompileFailed, Message: "入口不存在"},
	} {
		got, r, err := roundtrip(t, NewResult(tm, res)).Response(Result)
		require.NoError(t, err)
		res.Duration = tm.Wall
		assert.Equal(t, res, r)
		assert.Equal(t, tm, got)
	}
}

func TestMalformedFrames(t *testing.T) {
	for _, b := range [][]byte{{}, {byte(Ready), 0}, {byte(Run), 0, 0, 0, 3}, {byte(Ready), 0, 0, 0, 0}, {byte(Result), 255, 255, 255, 255}, {10, 0, 0, 0, 1, 0}} {
		_, err := Read(bytes.NewReader(b))
		require.Error(t, err)
	}
	for _, f := range []Frame{{Kind: Ready}, {Kind: Result, Body: make([]byte, biz.MaxPayload+resultSize+1)}} {
		require.ErrorIs(t, f.Write(io.Discard), ErrInvalid)
	}
	for _, f := range []Frame{NewRun(0, biz.Input{}), {Kind: Run, Body: []byte{1, 1, 0}}, {Kind: Run, Body: []byte{1, 0, 1, 0xff}}, {Kind: Ready}} {
		_, _, err := f.Input()
		require.ErrorIs(t, err, ErrInvalid)
	}
	_, _, err := NewLoad(nil, biz.Source{Code: "\xff"}).Source()
	require.ErrorIs(t, err, ErrInvalid)
	corrupt := NewResult(Timing{}, biz.Result{Status: biz.OK})
	binary.BigEndian.PutUint64(corrupt.Body, 1<<63)
	for _, f := range []Frame{corrupt, NewLoaded(Timing{}, "\xff"), NewResult(Timing{}, biz.Result{Status: biz.Exception}), NewResult(Timing{}, biz.Result{Status: biz.Exception, Message: "\xff"}), NewResult(Timing{}, biz.Result{Status: 44}), {Kind: Run}} {
		_, _, err := f.Response(f.Kind)
		require.ErrorIs(t, err, ErrInvalid)
	}
	_, _, err = NewLoaded(Timing{}, "").Response(Result)
	require.ErrorIs(t, err, ErrInvalid)
	err = NewLoaded(Timing{}, "").Write(shortWriter{})
	require.ErrorIs(t, err, io.ErrShortWrite)
}

type shortWriter struct{}

func (shortWriter) Write([]byte) (int, error) { return 0, nil }

func FuzzReadFrame(f *testing.F) {
	for _, seed := range []Frame{{Kind: Ready, Body: []byte("dev")}, NewLoad(nil, biz.Source{Code: "x"}), NewRun(biz.Transform, biz.Input{Topic: "a"}), NewResult(Timing{}, biz.Result{Status: biz.OK}), NewLoaded(Timing{}, "语法错误")} {
		var data bytes.Buffer
		require.NoError(f, seed.Write(&data))
		f.Add(data.Bytes())
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		v, err := Read(bytes.NewReader(b))
		if err != nil {
			require.True(t, errors.Is(err, io.EOF) || errors.Is(err, ErrInvalid) || errors.Is(err, io.ErrUnexpectedEOF))
			return
		}
		require.LessOrEqual(t, len(v.Body), biz.MaxPayload+biz.MaxTopic+3)
		roundtrip(t, v)
		_, _, _ = v.Input()
		_, _, _ = v.Source()
		_, _, _ = v.Response(v.Kind)
	})
}

func TestRuleFrameKeys(t *testing.T) {
	k := biz.Key{TenantID: uuid.UUID{1}, RuleID: uuid.UUID{2}, VersionID: uuid.UUID{3}, NodeID: "transform", SourceSHA256: [32]byte{1}}
	cacheKey := func(key biz.Key) string {
		out, _, err := roundtrip(t, NewLoad(&key, biz.Source{Code: "x"})).Source()
		require.NoError(t, err)
		return out
	}
	id := cacheKey(k)
	for _, change := range []func(*biz.Key){
		func(q *biz.Key) { q.TenantID[0]++ },
		func(q *biz.Key) { q.RuleID[0]++ },
		func(q *biz.Key) { q.VersionID[0]++ },
		func(q *biz.Key) { q.SourceSHA256[0]++ },
		func(q *biz.Key) { q.NodeID = "other" },
	} {
		q := k
		change(&q)
		require.NotEqual(t, id, cacheKey(q))
	}
	require.NotEqual(t, id, cacheKey(biz.Key{TenantID: k.TenantID, ProductID: k.RuleID, Version: 1}))
	frame := NewRun(biz.RuleTransform, biz.Input{Data: []byte("{}")})
	fn, input, err := roundtrip(t, frame).Input()
	require.NoError(t, err)
	require.Equal(t, biz.RuleTransform, fn)
	require.Equal(t, "{}", string(input.Data))
	_, _, err = NewRun(biz.RuleTransform, biz.Input{Topic: "forbidden"}).Input()
	require.ErrorIs(t, err, ErrInvalid)
}
