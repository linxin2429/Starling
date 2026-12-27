package executor

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/buildinfo"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/script/internal/biz"
	"github.com/linxin2429/Starling/services/script/internal/data/frame"
)

// serveUntilExit 模拟在每次加载后的第三条输入上因内存超限退出的子进程。
func serveUntilExit() error {
	if err := (frame.Frame{Kind: frame.Ready, Body: []byte(buildinfo.Version)}).Write(os.Stdout); err != nil {
		return err
	}
	timing := frame.Timing{CPU: time.Millisecond, Wall: time.Millisecond}
	for loaded := 0; ; loaded++ {
		req, err := frame.Read(os.Stdin)
		if err != nil {
			return err
		}
		switch {
		case req.Kind == frame.Load:
			loaded = 0
			err = frame.NewLoaded(timing, "").Write(os.Stdout)
		case loaded < 3:
			_, in, _ := req.Input()
			err = frame.NewResult(timing, biz.Result{Status: biz.OK, Data: in.Data}).Write(os.Stdout)
		default:
			_, _ = os.Stderr.WriteString("fatal error: runtime: out of memory\n")
			return os.Stdout.Close()
		}
		if err != nil {
			return err
		}
	}
}

func inputs(n int, body func(i int) []byte) []biz.Input {
	out := make([]biz.Input, n)
	for i := range out {
		out[i].Data = body(i)
	}
	return out
}

func runAll(t *testing.T, s *session, in []biz.Input) []biz.Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	out := make([]biz.Result, len(in))
	for i := range in {
		r, err := s.Run(ctx, biz.Decode, in[i], in[i+1:])
		require.NoError(t, err)
		out[i] = r
	}
	return out
}

// 提前送入的输入按次序返回，做完一批后子进程继续供下一批使用。超过单次上限的批次与大报文同样适用。
func TestStreamOrder(t *testing.T) {
	cfg, m := opts(t, "normal")
	p := testPool(t, cfg)
	s := acquire(t, p)
	old := s.proc
	const code = "function rawDataToProtocol(b){ if(b[0]===7) throw new Error('bad'); return [b[0], b.length] }"
	for _, size := range []int{1, 40 << 10, biz.MaxPayload} {
		require.NoError(t, s.Load(t.Context(), nil, biz.Source{Code: code}))
		in := inputs(40, func(i int) []byte { return append([]byte{byte(i)}, make([]byte, size-1)...) })
		for i, r := range runAll(t, s, in) {
			if i == 7 {
				assert.Equal(t, biz.Exception, r.Status)
				continue
			}
			require.Equal(t, biz.OK, r.Status, "%+v", r)
			assert.Equal(t, fmt.Sprintf("[%d,%d]", i, size), string(r.Data))
		}
		require.Nil(t, s.ahead)
	}
	release(t, s)
	s = acquire(t, p)
	assert.Same(t, old, s.proc)
	assert.Empty(t, m.exits)
	release(t, s)
}

// 超时只由正在执行的那一条承担，已送入但还没有执行的输入在新子进程上继续。
func TestStreamTimeout(t *testing.T) {
	cfg, m := opts(t, "normal")
	p := testPool(t, cfg)
	s := acquire(t, p)
	require.NoError(t, s.Load(t.Context(), nil, biz.Source{Code: `
function rawDataToProtocol(b) {
    if(b[0]===5) Array.prototype.indexOf.call({length: 300000000}, 1);
    return [b[0]];
}`}))
	for i, r := range runAll(t, s, inputs(12, func(i int) []byte { return []byte{byte(i)} })) {
		if i == 5 {
			assert.Equal(t, biz.Timeout, r.Status)
			continue
		}
		require.Equal(t, biz.OK, r.Status, "%d %+v", i, r)
		assert.Equal(t, fmt.Sprintf("[%d]", i), string(r.Data))
	}
	assert.Equal(t, map[string]int{"timeout": 1}, m.exits)
	release(t, s)
}

// 子进程退出前已经写出的结果仍然有效，只有没有结果的那一条记为失败。
func TestStreamExit(t *testing.T) {
	cfg, m := opts(t, "third")
	p := testPool(t, cfg)
	s := acquire(t, p)
	require.NoError(t, s.Load(t.Context(), nil, biz.Source{Code: "x"}))
	for i, r := range runAll(t, s, inputs(9, func(i int) []byte { return []byte{'0' + byte(i)} })) {
		if i%3 == 2 {
			assert.Equal(t, biz.ReasonMemory, r.Reason, "%d", i)
			continue
		}
		assert.Equal(t, fmt.Sprint(i), string(r.Data))
	}
	assert.Equal(t, 3, m.count("memory"))
	release(t, s)
}

// 批次提前结束或被取消时，还有输入没有做完的子进程不能交给下一批。
func TestStreamAbandoned(t *testing.T) {
	cfg, m := opts(t, "normal")
	p := testPool(t, cfg)
	s := acquire(t, p)
	old := s.proc
	const code = "function rawDataToProtocol(b){ while(b[0]){} return [1] }"
	require.NoError(t, s.Load(t.Context(), nil, biz.Source{Code: code}))
	in := []biz.Input{{}, {Data: []byte{1}}, {Data: []byte{1}}}
	r, err := s.Run(t.Context(), biz.Decode, in[0], in[1:])
	require.NoError(t, err)
	require.Equal(t, biz.OK, r.Status)
	release(t, s)
	assert.True(t, old.dead())
	assert.Equal(t, 1, m.count("recycle"))

	s = acquire(t, p)
	require.NotSame(t, old, s.proc)
	require.NoError(t, s.Load(t.Context(), nil, biz.Source{Code: code}))
	_, err = s.Run(t.Context(), biz.Decode, in[0], in[1:])
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = s.Run(ctx, biz.Decode, in[1], in[2:])
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, s.ahead)
	release(t, s)
	require.NoError(t, p.Ready(t.Context()))
}

// 写入失败由第一条没有结果的输入承担。
func TestStreamWriteFailure(t *testing.T) {
	cfg, _ := opts(t, "normal")
	p := testPool(t, cfg)
	s := acquire(t, p)
	require.NoError(t, s.proc.in.Close())
	ahead := s.proc.send(biz.Decode, make([]biz.Input, 2))
	require.NotEmpty(t, ahead.next(t.Context()).failure)
	ahead = s.proc.send(biz.Decode, []biz.Input{{Topic: strings.Repeat("a", biz.MaxTopic), Data: make([]byte, biz.MaxPayload+1)}})
	require.ErrorIs(t, (<-ahead.results).err, frame.ErrInvalid)
	release(t, s)
}

// BenchmarkBatch 比较 16 条输入逐条往返与提前送入的整批耗时。
func BenchmarkBatch(b *testing.B) {
	for _, ahead := range []bool{false, true} {
		b.Run(fmt.Sprintf("ahead=%t", ahead), func(b *testing.B) {
			exe, err := os.Executable()
			require.NoError(b, err)
			p, err := Open(b.Context(), Options{
				Clock: clock.Real(), Executable: exe, Slots: 1, Observer: &observations{}, MemoryLimit: 256 << 20,
			})
			require.NoError(b, err)
			defer func() { assert.NoError(b, p.Close(context.WithoutCancel(b.Context()))) }()
			key := biz.Key{Version: 1}
			in := make([]biz.Input, 16)
			for b.Loop() {
				s, err := p.Acquire(b.Context(), key, biz.Decode)
				require.NoError(b, err)
				require.NoError(b, s.Load(b.Context(), &key, biz.Source{Code: "function rawDataToProtocol(b){return [b.length]}"}))
				for i := range in {
					var next []biz.Input
					if ahead {
						next = in[i+1:]
					}
					r, err := s.Run(b.Context(), biz.Decode, in[i], next)
					require.NoError(b, err)
					require.Equal(b, biz.OK, r.Status, "%+v", r)
				}
				s.Release(func() {})
			}
		})
	}
}
