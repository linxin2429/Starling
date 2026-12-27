package scriptclient

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/resolver"
	manualresolver "google.golang.org/grpc/resolver/manual"
	"google.golang.org/protobuf/proto"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/grpcx"
)

type observedBatch struct {
	tenant string
	n      int
}

// crashPeer 只在收到完整的请求体后注入故障。HTTP/2 对 http.ErrAbortHandler 会发出
// RST_STREAM(INTERNAL_ERROR)，直接关闭连接则模拟服务进程在执行中退出。
func crashPeer(t *testing.T, observe func(observedBatch)) string {
	t.Helper()
	rpc := grpc.NewServer()
	scriptv1.RegisterInternalServiceServer(rpc, &server{run: func(_ context.Context, _ *scriptv1.ScriptRef, items []*scriptv1.ScriptInput) ([]*scriptv1.ScriptOutput, error) {
		return echo(items), nil
	}})
	t.Cleanup(rpc.Stop)
	var peer *httptest.Server
	peer = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil || len(raw) < 5 {
			t.Errorf("无效的 gRPC 请求帧，长度 %d，错误 %v", len(raw), err)
			return
		}
		var req scriptv1.DecodeRawRequest
		if err := proto.Unmarshal(raw[5:], &req); err != nil {
			t.Errorf("解码 gRPC 请求失败 %v", err)
			return
		}
		observe(observedBatch{tenant: req.GetScript().GetTenantId(), n: len(req.GetInputs())})
		switch r.Header.Get("Test-Action") {
		case "reset":
			panic(http.ErrAbortHandler)
		case "disconnect":
			peer.CloseClientConnections()
			return
		default:
			r.Body = io.NopCloser(bytes.NewReader(raw))
			rpc.ServeHTTP(w, r)
		}
	}))
	peer.Config.Protocols = new(http.Protocols)
	peer.Config.Protocols.SetUnencryptedHTTP2(true)
	peer.Start()
	t.Cleanup(peer.Close)
	return peer.Listener.Addr().String()
}

func action(t *testing.T, mode string) context.Context {
	t.Helper()
	return metadata.AppendToOutgoingContext(t.Context(), "test-action", mode)
}

func TestServerExitAndStreamReset(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"disconnect", "reset"} {
		t.Run(mode, func(t *testing.T) {
			var a, b atomic.Int32
			addresses := []resolver.Address{
				{Addr: crashPeer(t, func(observedBatch) { a.Add(1) })},
				{Addr: crashPeer(t, func(observedBatch) { b.Add(1) })},
			}
			r := manualresolver.NewBuilderWithScheme("testpeers")
			r.InitialState(resolver.State{Addresses: addresses})
			cfg := config()
			cfg.Pools["p0"] = grpcx.ClientConfig{Target: "testpeers:///pool"}
			cfg.PoolBreaker.Failures = 1
			c := startClient(t, cfg, nil, slog.New(slog.DiscardHandler), WithDialOptions(grpc.WithResolvers(r), grpc.WithNoProxy()))
			// 确认两个副本均已接受业务流量，再注入故障。
			require.Eventually(t, func() bool {
				_, err := c.Decode(t.Context(), script(), input(1))
				return err == nil && a.Load() > 0 && b.Load() > 0
			}, 5*time.Second, time.Millisecond)
			before := a.Load() + b.Load()
			out, err := c.Decode(action(t, mode), script(), input(5))
			require.ErrorIs(t, err, ErrPoolUnavailable)
			require.Len(t, out, 5)
			assert.Equal(t, before+1, a.Load()+b.Load(), "处理中断后不得转向其他副本重试")
			assert.True(t, c.PoolAvailable("p0"))
			require.Contains(t, c.scripts.keys, script())
			assert.Equal(t, suspect, c.scripts.keys[script()].mode)
			assert.Zero(t, c.scripts.keys[script()].interruptions)
		})
	}
}

func TestTenantIsolationAndHalfOpen(t *testing.T) {
	t.Parallel()
	batches := make(chan observedBatch, 64)
	cfg := config()
	cfg.Pools["p0"] = grpcx.ClientConfig{Target: crashPeer(t, func(b observedBatch) { batches <- b })}
	cfg.PoolBreaker.Failures = 1
	buf := &bytes.Buffer{}
	clk := manualClock()
	c := startClient(t, cfg, prometheus.NewRegistry(), slog.New(slog.NewJSONHandler(buf, nil)), WithClock(clk))
	ref := script()
	data := input(6)
	data[0].Data = []byte("private_sample")
	send := func(mode string, ref ScriptRef, expectedSizes ...int) []Output {
		t.Helper()
		out, err := c.Decode(action(t, mode), ref, data)
		if mode == "reset" {
			require.ErrorIs(t, err, ErrPoolUnavailable)
		} else {
			require.NoError(t, err)
		}
		require.Len(t, out, len(data))
		for i, v := range out {
			assert.Equal(t, data[i].ID, v.ID)
			if mode == "reset" {
				assert.Same(t, err, v.Err)
			}
		}
		for _, size := range expectedSizes {
			assert.Equal(t, observedBatch{tenant: ref.TenantID.String(), n: size}, read(t, batches))
		}
		require.Empty(t, batches)
		return out
	}
	blocked := func() {
		t.Helper()
		out := send("ok", ref)
		for _, v := range out {
			assert.EqualValues(t, 6801, v.DeviceCode)
			assert.Equal(t, "client_circuit_open", v.Reason)
			assert.NoError(t, v.Err)
		}
	}
	send("reset", ref, 6)
	for range 3 {
		send("reset", ref, 1)
	}
	blocked()

	for _, other := range []ScriptRef{
		{TenantID: ref.TenantID, ProductID: ref.ProductID, Version: ref.Version + 1},
		{TenantID: ref.TenantID, ProductID: script().TenantID, Version: ref.Version},
		{TenantID: ref.ProductID, ProductID: ref.ProductID, Version: ref.Version},
	} {
		out := send("ok", other, 6)
		assert.EqualValues(t, 200, out[0].DeviceCode)
	}
	for _, minutes := range []time.Duration{5, 10, 20, 40, 60, 60} {
		clk.Advance(minutes*time.Minute - time.Nanosecond)
		blocked()
		clk.Advance(time.Nanosecond)
		send("reset", ref, 1)
		blocked()
	}
	clk.Advance(time.Hour)
	send("ok", ref, 1, 5)
	send("ok", ref, 6)
	assert.Empty(t, c.scripts.keys)

	for range 2 {
		c.OpenCircuit(ref.TenantID, ref.ProductID, ref.Version)
	}
	clk.Advance(24 * time.Hour)
	blocked()
	c.ResetCircuit(ref.TenantID, ref.ProductID, ref.Version)
	send("ok", ref, 6)
	assert.True(t, c.PoolAvailable("p0"))
	assert.EqualValues(t, 1, testutil.ToFloat64(c.scripts.metrics.suspect.WithLabelValues("p0")))
	assert.EqualValues(t, 8, testutil.ToFloat64(c.scripts.metrics.keyOpen.WithLabelValues("p0")))
	for _, field := range []string{"tenant_id", "product_id", "script_version", ref.TenantID.String(), ref.ProductID.String(), "pool", "p0", "WARN", "INFO"} {
		assert.Contains(t, buf.String(), field)
	}
	assert.NotContains(t, buf.String(), "private_sample")
}

func TestSuspectCallsSerializedAcrossTenants(t *testing.T) {
	t.Parallel()
	a, b := script(), script()
	b.TenantID[15]++
	entered := make(chan observedBatch, 32)
	block := make(chan struct{})
	release := sync.OnceFunc(func() { close(block) })
	var hold atomic.Bool
	cfg := config()
	cfg.Pools["p0"] = grpcx.ClientConfig{Target: crashPeer(t, func(batch observedBatch) {
		entered <- batch
		if hold.Load() && batch.tenant == a.TenantID.String() {
			<-block
		}
	})}
	clk := manualClock()
	c := startClient(t, cfg, nil, slog.New(slog.DiscardHandler), WithClock(clk))
	defer release()
	// A、B 的普通批同时受中断影响，两个键均为疑似。
	for _, ref := range []ScriptRef{a, b} {
		_, err := c.Decode(action(t, "reset"), ref, input(7))
		require.ErrorIs(t, err, ErrPoolUnavailable)
		assert.Equal(t, 7, read(t, entered).n)
	}
	run := func(ref ScriptRef, mode string) <-chan error {
		done := make(chan error, 1)
		go func() { _, err := c.Decode(action(t, mode), ref, input(7)); done <- err }()
		return done
	}
	hold.Store(true)
	doneA := run(a, "reset")
	require.Equal(t, observedBatch{tenant: a.TenantID.String(), n: 1}, read(t, entered))
	doneB := run(b, "ok")
	require.Equal(t, 200*time.Millisecond, read(t, clk.started))
	assert.Empty(t, entered)
	// B 单条探测成功，恢复普通批；A 之后仍要靠隔离调用计数。
	release()
	assert.ErrorIs(t, read(t, doneA), ErrPoolUnavailable)
	assert.NoError(t, read(t, doneB))
	for _, n := range []int{1, 6} {
		assert.Equal(t, observedBatch{tenant: b.TenantID.String(), n: n}, read(t, entered))
	}
	for range 2 {
		_, err := c.Decode(action(t, "reset"), a, input(7))
		require.ErrorIs(t, err, ErrPoolUnavailable)
		assert.Equal(t, 1, read(t, entered).n)
	}
	assert.True(t, c.scripts.blocked(a))
	for range 5 {
		_, err := c.Decode(action(t, "reset"), b, input(7))
		require.ErrorIs(t, err, ErrPoolUnavailable)
		assert.Equal(t, 7, read(t, entered).n)
		_, err = c.Decode(t.Context(), b, input(7))
		require.NoError(t, err)
		assert.Equal(t, 1, read(t, entered).n)
		assert.Equal(t, 6, read(t, entered).n)
	}
	assert.NotContains(t, c.scripts.keys, b)
	assert.True(t, c.scripts.blocked(a))
}

func TestManualInterventionWinsOverStaleCall(t *testing.T) {
	t.Parallel()
	for _, reset := range []bool{true, false} {
		t.Run(map[bool]string{true: "重置", false: "打开"}[reset], func(t *testing.T) {
			ref := script()
			started := make(chan struct{}, 1)
			block := make(chan struct{})
			release := sync.OnceFunc(func() { close(block) })
			cfg := config()
			cfg.Pools["p0"] = grpcx.ClientConfig{Target: crashPeer(t, func(observedBatch) { started <- struct{}{}; <-block })}
			c := startClient(t, cfg, nil, slog.New(slog.DiscardHandler))
			defer release()
			done := make(chan error, 1)
			go func() { _, err := c.Decode(action(t, "reset"), ref, input(4)); done <- err }()
			read(t, started)
			if reset {
				c.ResetCircuit(ref.TenantID, ref.ProductID, ref.Version)
			} else {
				c.OpenCircuit(ref.TenantID, ref.ProductID, ref.Version)
			}
			release()
			require.ErrorIs(t, read(t, done), ErrPoolUnavailable)
			if reset {
				assert.Empty(t, c.scripts.keys)
			} else {
				assert.True(t, c.scripts.blocked(ref))
			}
		})
	}
}
