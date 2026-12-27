package sandbox

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/buildinfo"
	"github.com/linxin2429/Starling/services/script/internal/biz"
	"github.com/linxin2429/Starling/services/script/internal/data/frame"
)

func TestServe(t *testing.T) {
	in, request := io.Pipe()
	response, out := io.Pipe()
	defer request.Close()
	defer response.Close()
	done := make(chan error, 1)
	closed := make(chan struct{})
	go func() { done <- Serve(in, out, func() { close(closed) }) }()
	ready, err := frame.Read(response)
	require.NoError(t, err)
	require.Equal(t, frame.Ready, ready.Kind)
	require.Equal(t, buildinfo.Version, string(ready.Body))
	exchange := func(req frame.Frame, want frame.Kind) biz.Result {
		t.Helper()
		require.NoError(t, req.Write(request))
		v, err := frame.Read(response)
		require.NoError(t, err)
		_, res, err := v.Response(want)
		require.NoError(t, err)
		return res
	}
	load := func(key *biz.Key, code string) string {
		return exchange(frame.NewLoad(key, biz.Source{Code: code}), frame.Loaded).Message
	}
	run := func() biz.Result { return exchange(frame.NewRun(biz.Decode, biz.Input{}), frame.Result) }
	key := &biz.Key{Version: 1}
	require.Empty(t, load(key, "let n=0; function rawDataToProtocol(){ return [n++] }"))
	for range 2 {
		assert.Equal(t, "[0]", string(run().Data))
	}
	require.Empty(t, load(nil, "const rawDataToProtocol=()=>[2]"))
	assert.Equal(t, "[2]", string(run().Data))
	require.Empty(t, load(key, "invalid if not cached !"))
	assert.Equal(t, "[0]", string(run().Data))
	require.Contains(t, load(nil, "const user_secret=;"), "语法错误")
	require.Empty(t, load(nil, "while(true){}"))
	timeout := run()
	assert.Equal(t, biz.Timeout, timeout.Status)
	assert.Empty(t, timeout.Implemented)
	assert.GreaterOrEqual(t, timeout.Duration, 50*time.Millisecond)
	require.Empty(t, load(nil, "function rawDataToProtocol(){while(true){}}"))
	timeout = run()
	assert.Equal(t, biz.Timeout, timeout.Status)
	assert.Equal(t, []biz.Function{biz.Decode}, timeout.Implemented)
	require.NoError(t, request.Close())
	require.NoError(t, <-done)
	<-closed
}

func TestServeInvalid(t *testing.T) {
	for _, req := range []frame.Frame{{Kind: frame.Ready, Body: []byte("oops")}, frame.NewRun(biz.Decode, biz.Input{}), frame.NewLoad(nil, biz.Source{Code: "\xff"})} {
		var input bytes.Buffer
		require.NoError(t, req.Write(&input))
		require.ErrorIs(t, Serve(io.NopCloser(&input), io.Discard, nil), frame.ErrInvalid)
	}
	require.Error(t, Serve(io.NopCloser(bytes.NewReader([]byte{0})), io.Discard, nil))
}
