package pipeline

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestShortCircuitLogs(t *testing.T) {
	for _, tc := range []struct {
		phase, msg, pool, dependency string
		want                         error
	}{
		{"large", "处理依赖熔断打开", "", "product", errFailed},
		{"large", "处理依赖熔断打开", "", "events", errFailed},
		{"large", "处理依赖熔断打开", "", "script_retry", errFailed},
		{"large", "处理依赖熔断打开", "", "scheduler", nil},
		{"slow", "脚本版本熔断打开", "p0", "", errInvalid},
		{"crash", "脚本版本熔断手动重置", "p0", "", errInvalid},
		{"fault", "脚本池熔断打开", "p1", "", nil},
		{"fault", "脚本池熔断打开", "p0", "", errFailed},
		{"crash", "脚本池熔断打开", "p0", "", nil},
	} {
		data := []byte(`{"time":"1970-01-01T00:00:02Z","pool":"` + tc.pool + `","msg":"` + tc.msg + `","dependency":"` + tc.dependency + `"}`)
		require.ErrorIs(t, checkGates(data, period{tc.phase, 1000, 3000, true}, "p0"), tc.want)
		require.NoError(t, checkGates(data, period{tc.phase, 1000, 2000, true}, "p0"))
	}
}

func TestScriptEvidence(t *testing.T) {
	ctx := t.Context()
	e, m := timedFault(t, scriptSlow)
	e.t.Phases[0].Name = "slow"
	e.t.Phases[1].Name = "large"
	require.NoError(t, e.scriptEvidence(ctx))
	require.Len(t, m.commands, 5)
	e.l.Name = scriptAlloc
	x := Product{Tenant: "a", ID: idgen.NewString(), Version: 2}
	y := Product{Tenant: "e", ID: idgen.NewString(), Version: 1}
	scriptGateway(t, e, x, y)
	e.users["e"] = &account{Pool: "p0"}
	e.cat.Products = []Product{x, y}
	e.t.Phases[0].Name = "fault"
	e.t.Phases[1].Name = "crash"
	vs, err := e.containers.replicas(ctx, "processor", 2)
	require.NoError(t, err)
	e.proxy = &crashProxy{callers: vs}
	require.NoError(t, e.scriptEvidence(ctx))
	e.cat.Products[1].Version = 2
	require.ErrorIs(t, e.scriptEvidence(ctx), errInvalid)
	e.cat.Products = nil
	require.Error(t, e.versions(ctx))
	require.Error(t, e.gateEvents(ctx, vs, "absent"))
	expected := errors.New("logs unavailable")
	e.containers.run = func(context.Context, ...string) ([]byte, error) { return nil, expected }
	require.ErrorIs(t, e.gateEvents(ctx, vs, "fault"), expected)
	e.l.Name = scriptSlow
	require.ErrorIs(t, e.scriptEvidence(ctx), expected)
	e.l.Name = baseline
	require.NoError(t, e.scriptEvidence(ctx))
}
