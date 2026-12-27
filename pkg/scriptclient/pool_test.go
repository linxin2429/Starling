package scriptclient

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
)

func TestPoolRecovery(t *testing.T) {
	t.Parallel()
	clk := manualClock()
	cfg := config()
	tenant := script()
	cfg.Pools["p1"] = grpcx.ClientConfig{Target: "passthrough:///p1"}
	cfg.Dedicated = map[uuid.UUID]string{tenant.TenantID: "p1"}
	var calls atomic.Int32
	svc := &server{run: func(_ context.Context, _ *scriptv1.ScriptRef, _ []*scriptv1.ScriptInput) ([]*scriptv1.ScriptOutput, error) {
		calls.Add(1)
		return nil, status.Error(codes.Unavailable, "unavailable")
	}}
	other := &server{run: func(_ context.Context, _ *scriptv1.ScriptRef, inputs []*scriptv1.ScriptInput) ([]*scriptv1.ScriptOutput, error) {
		return echo(inputs), nil
	}}
	hooks := make(chan bool, 8)
	live := atomic.Pointer[Client]{}
	hook := func(name string, available bool) {
		assert.Equal(t, "p1", name)
		assert.Equal(t, available, live.Load().PoolAvailable(name))
		hooks <- available
	}
	c := fakeClient(t, cfg, map[string]*server{"p0": other, "p1": svc}, WithClock(clk), WithPoolStateHook(hook))
	live.Store(c)
	serving := func(up bool) {
		status := grpc_health_v1.HealthCheckResponse_NOT_SERVING
		if up {
			status = grpc_health_v1.HealthCheckResponse_SERVING
		}
		svc.health.SetServingStatus("", status)
	}
	fail := func(n int) {
		t.Helper()
		for range n {
			_, err := c.Encode(t.Context(), tenant, input(1))
			require.ErrorIs(t, err, ErrPoolUnavailable)
		}
	}
	gauge := c.pools["p1"].breaker.gauge
	fail(4)
	assert.True(t, c.PoolAvailable("p1"))
	require.Empty(t, hooks)
	fail(1)
	// 打开的回调必须在第五次错误返回之前完成。
	require.Len(t, hooks, 1)
	assert.False(t, read(t, hooks))
	assert.False(t, c.PoolAvailable("p1"))
	assert.EqualValues(t, 1, testutil.ToFloat64(gauge))
	fail(5)
	assert.EqualValues(t, 5, calls.Load())
	_, err := c.RunDraft(t.Context(), tenant.TenantID, tenant.ProductID, "src", draftFunction, Input{ID: "a"})
	require.ErrorIs(t, err, ErrPoolUnavailable)
	second := tenant
	second.TenantID[0]++
	_, err = c.Encode(t.Context(), second, input(1))
	assert.NoError(t, err)
	assert.True(t, c.PoolAvailable("p0"))

	serving(false)
	clk.advance(t, 2*time.Second)
	require.Equal(t, 4*time.Second, read(t, clk.started))
	serving(true)
	clk.Advance(4 * time.Second)
	// 首次成功后按初始间隔确认，不再等待退避间隔。
	clk.advance(t, 2*time.Second)
	require.Equal(t, 2*time.Second, read(t, clk.started))
	assert.False(t, c.PoolAvailable("p1"))
	// 连续成功两次后再失败，退避间隔接着翻倍，需要重新积累三次成功。
	serving(false)
	clk.Advance(2 * time.Second)
	require.Equal(t, 8*time.Second, read(t, clk.started))
	serving(true)
	clk.Advance(8 * time.Second)
	clk.advance(t, 2*time.Second)
	clk.advance(t, 2*time.Second)
	assert.True(t, read(t, hooks))
	assert.EqualValues(t, 0, testutil.ToFloat64(gauge))
	assert.True(t, c.PoolAvailable("p1"))

	clk.Advance(59 * time.Second)
	fail(1)
	assert.False(t, read(t, hooks))
	// 观察期内重新打开时接着退避，确认仍按初始间隔。
	clk.advance(t, 16*time.Second)
	clk.advance(t, 2*time.Second)
	clk.advance(t, 2*time.Second)
	assert.True(t, read(t, hooks))
	fail(1)
	assert.False(t, read(t, hooks))
	clk.advance(t, 30*time.Second)
	clk.advance(t, 2*time.Second)
	clk.advance(t, 2*time.Second)
	assert.True(t, read(t, hooks))
	clk.Advance(time.Minute)
	fail(4)
	assert.True(t, c.PoolAvailable("p1"))
	fail(1)
	assert.False(t, read(t, hooks))
	require.Equal(t, 2*time.Second, read(t, clk.started))
	require.NoError(t, c.Close(t.Context()))
	assert.Zero(t, clk.Waiters())
}

func TestPoolExclusionsAndStaleCalls(t *testing.T) {
	t.Parallel()
	clk := manualClock()
	cfg := config()
	cfg.PoolBreaker.Failures = 2
	cfg.PoolBreaker.CloseSuccesses = 1
	svc := &server{run: func(_ context.Context, _ *scriptv1.ScriptRef, in []*scriptv1.ScriptInput) ([]*scriptv1.ScriptOutput, error) {
		switch in[0].GetId() {
		case "busy":
			return nil, errRPC(errorx.ResourceExhausted("SCRIPT_TENANT_BUSY", "busy"))
		case "corrupt":
			return nil, errRPC(errorx.Internal("INTERNAL", "corrupt").WithMetadata("cause", "source_mismatch"))
		case "ok":
			return echo(in), nil
		default:
			return nil, status.Error(codes.Unavailable, "server error")
		}
	}}
	c := fakeClient(t, cfg, map[string]*server{"p0": svc}, WithClock(clk))
	send := func(id string, want error) {
		t.Helper()
		_, err := c.Decode(t.Context(), script(), []Input{{ID: id}})
		require.ErrorIs(t, err, want)
	}
	send("platform", ErrPoolUnavailable)
	send("ok", nil)
	send("platform", ErrPoolUnavailable)
	for range 10 {
		send("busy", ErrTenantOverloaded)
		send("corrupt", ErrScriptCorrupted)
	}
	assert.True(t, c.PoolAvailable("p0"))
	old, err := c.pools["p0"].breaker.allow()
	require.NoError(t, err)
	send("platform", ErrPoolUnavailable)
	assert.False(t, c.PoolAvailable("p0"))
	clk.advance(t, 2*time.Second)
	require.Eventually(t, func() bool { return c.PoolAvailable("p0") }, time.Second*5, time.Millisecond)
	old(ErrPoolUnavailable)
	assert.True(t, c.PoolAvailable("p0"))
}

func TestRefusedConnection(t *testing.T) {
	t.Parallel()
	c := fakeClient(t, config(), nil)
	for range 12 {
		_, err := c.Decode(t.Context(), script(), input(1))
		require.ErrorIs(t, err, ErrPoolUnavailable)
	}
	assert.False(t, c.PoolAvailable("p0"))
	assert.Empty(t, c.scripts.keys)
}

func TestDraftFailures(t *testing.T) {
	t.Parallel()
	ref := script()
	svc := &server{draft: func(_ context.Context, req *scriptv1.RunDraftScriptRequest) (*scriptv1.RunDraftScriptResponse, error) {
		switch req.GetInput().GetId() {
		case "busy":
			return nil, errRPC(errorx.ResourceExhausted("SCRIPT_TENANT_BUSY", "busy").WithMetadata("retry_after_ms", "100"))
		case "invalid":
			return nil, errRPC(errorx.InvalidArgument("INVALID_ARGUMENT", "invalid"))
		case "missing":
			return &scriptv1.RunDraftScriptResponse{}, nil
		default:
			return nil, status.Error(codes.Unavailable, "server")
		}
	}}
	cfg := config()
	cfg.PoolBreaker.Failures = 2
	c := fakeClient(t, cfg, map[string]*server{"p0": svc})
	run := func(id string) error {
		_, err := c.RunDraft(t.Context(), ref.TenantID, ref.ProductID, "source", draftFunction, Input{ID: id})
		return err
	}
	for range 4 {
		e, ok := errors.AsType[*errorx.Error](run("busy"))
		require.True(t, ok)
		assert.Equal(t, "SCRIPT_TENANT_BUSY", e.Reason())
		assert.Equal(t, "100", e.Metadata()["retry_after_ms"])
		assert.Equal(t, "INVALID_ARGUMENT", errorx.ReasonOf(run("invalid")))
	}
	assert.True(t, c.PoolAvailable("p0"))
	assert.ErrorIs(t, run("missing"), ErrPoolUnavailable)
	assert.ErrorIs(t, run("other"), ErrPoolUnavailable)
	assert.False(t, c.PoolAvailable("p0"))
}

func TestMalformedResponses(t *testing.T) {
	t.Parallel()
	orig := input(1)
	invalid := [][]*scriptv1.ScriptOutput{
		nil,
		{{Id: "different", Status: scriptv1.ScriptOutput_STATUS_OK}},
		{{Id: "0", Status: scriptv1.ScriptOutput_STATUS_UNSPECIFIED}},
		{{Id: "0", Status: scriptv1.ScriptOutput_STATUS_COMPILE_ERROR}},
	}
	for _, bad := range invalid {
		svc := &server{run: func(context.Context, *scriptv1.ScriptRef, []*scriptv1.ScriptInput) ([]*scriptv1.ScriptOutput, error) {
			return bad, nil
		}}
		c := fakeClient(t, config(), map[string]*server{"p0": svc})
		out, err := c.Decode(t.Context(), script(), orig)
		require.ErrorIs(t, err, ErrPoolUnavailable)
		assert.Same(t, err, out[0].Err)
	}
}
