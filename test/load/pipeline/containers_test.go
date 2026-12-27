package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// 等待测试只推进受控时钟，不对宿主机的 Docker 进程发送任何命令。
type stepClock struct{ *clock.Fake }

func (s stepClock) NewTimer(delay time.Duration) clock.Timer {
	timer := s.Fake.NewTimer(delay)
	s.Advance(delay)
	return timer
}

type serviceModel struct {
	states   map[string]containerState
	commands []string
}

func (m *serviceModel) engine(_ context.Context, args ...string) ([]byte, error) {
	m.commands = append(m.commands, strings.Join(args, " "))
	switch args[0] {
	case "ps":
		return m.ids(args[len(args)-1])
	case "inspect":
		if strings.Contains(args[2], "NetworkSettings") {
			return []byte(`{"starling-load-test_default":{"IPAddress":"172.24.0.3","Gateway":"172.24.0.1"}}`), nil
		}
		return json.Marshal(m.states[args[3]])
	case "exec", "compose":
		return nil, nil
	case "logs":
		return []byte("parse-error\n"), nil
	default:
		for _, id := range args[1:] {
			if strings.HasPrefix(id, "--") {
				continue
			}
			m.states[id] = containerState{Running: !slices.Contains([]string{"stop", "kill"}, args[0]), Paused: args[0] == "pause"}
		}
		return nil, nil
	}
}

func (m *serviceModel) ids(label string) ([]byte, error) {
	service, _ := strings.CutPrefix(label, "label=com.docker.compose.service=")
	n := 1
	if strings.HasPrefix(service, "script-") || service == "processor" || service == "scheduler" {
		n = 2
	}
	ids := make([]string, 0, n)
	for i := range n {
		id := fmt.Sprintf("%064x", []byte(service+fmt.Sprint(i)))
		ids = append(ids, id)
		if _, ok := m.states[id]; !ok {
			m.states[id] = containerState{Running: true}
		}
	}
	return []byte(strings.Join(ids, "\n")), nil
}

func virtualFault(t *testing.T, name string) (*experiment, *serviceModel) {
	t.Helper()
	l := testLayout(t, name)
	fixtureEnv(t, l)
	m := &serviceModel{states: map[string]containerState{}}
	clk := stepClock{clock.NewFake(time.Unix(1000, 0).UTC())}
	e := &experiment{job: &job{
		clk: clk, l: l, containers: containers{l, clk, m.engine}, r: l.record(),
		prepared: prepared{users: accounts{"a": {Pool: "p0"}}},
	}}
	return e, m
}

func TestLimitedContainerSelection(t *testing.T) {
	e, m := virtualFault(t, scriptAlloc)
	c, ctx := e.containers, t.Context()
	vs, err := c.replicas(ctx, "processor", 2)
	require.NoError(t, err)
	require.Contains(t, m.commands[0], "label=com.docker.compose.project=starling-load-test")
	require.Contains(t, m.commands[0], "label=com.docker.compose.service=processor")
	require.Len(t, vs, 2)
	_, err = c.replicas(ctx, "processor", 1)
	require.ErrorIs(t, err, errInvalid)
	_, err = c.replicas(ctx, "postgres", 1)
	require.Error(t, err)
	ip, gateway, err := c.network(ctx, vs[0])
	require.NoError(t, err)
	require.Equal(t, "172.24.0.3", ip)
	require.Equal(t, "172.24.0.1", gateway)

	require.NoError(t, c.processor(ctx, "script-overlay.yaml"))
	last := m.commands[len(m.commands)-1]
	require.Contains(t, last, "compose -p starling-load-test")
	require.Contains(t, last, "--no-deps --force-recreate processor")
	require.Error(t, c.control(ctx, "rm", vs...))
	require.Error(t, c.control(ctx, "stop", replica{service: "postgres"}))
	require.Error(t, c.taos(ctx, vs[0], true))
	e.l.Name = smoke
	require.Error(t, c.control(ctx, "stop", vs...))
	require.Error(t, c.processor(ctx, ""))
	_, err = c.replicas(ctx, "valkey", 1)
	require.Error(t, err)
}

func TestContainerRecoveryOnCancellation(t *testing.T) {
	ctx := t.Context()
	for _, action := range []string{"pause", "kill", "stop"} {
		t.Run(action, func(t *testing.T) {
			e, m := virtualFault(t, scriptDown)
			vs, err := e.pool(ctx)
			require.NoError(t, err)
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			require.ErrorIs(t, e.containers.hold(canceled, vs, action, time.Minute), context.Canceled)
			for _, v := range vs {
				require.True(t, m.states[v.id].Running)
				require.False(t, m.states[v.id].Paused)
			}
		})
	}
}

func TestAdapterOutageDuration(t *testing.T) {
	e, m := virtualFault(t, outage)
	start := e.clk.Now()
	require.NoError(t, e.containers.outage(t.Context(), e.r, e.waitOutage))
	require.Equal(t, 30*time.Minute, e.clk.Since(start))
	cmds := strings.Join(m.commands, "\n")
	for _, part := range []string{"service=tdengine-reader-adapter", "kill -STOP", "kill -CONT", "taosadapter", "start "} {
		require.Contains(t, cmds, part)
	}
	require.NotContains(t, cmds, "kill -KILL")
}

func TestScriptInterventions(t *testing.T) {
	for _, tc := range []struct {
		name, phase string
		duration    time.Duration
	}{
		{scriptDown, "fault", 10 * time.Minute}, {scriptMedium, "one_processor", 5 * time.Minute}, {scriptTenant, "backlog", 12 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, m := virtualFault(t, tc.name)
			at := e.clk.Now()
			next := at.Add(10 * time.Minute)
			e.t = timeline{Phases: []period{
				{tc.phase, at.UnixMilli(), next.UnixMilli(), true},
				{"rolling", next.UnixMilli(), next.Add(5 * time.Minute).UnixMilli(), true},
			}}
			require.NoError(t, e.inject(t.Context()))
			require.Equal(t, tc.duration, e.clk.Since(at))
			require.ErrorIs(t, e.wait(t.Context(), tc.phase), errInvalid)
			for _, s := range m.states {
				require.True(t, s.Running)
			}
		})
	}
}

func TestRecoveryAfterPartialFailure(t *testing.T) {
	e, m := virtualFault(t, scriptMedium)
	ctx := t.Context()
	c := e.containers
	vs, err := c.replicas(ctx, "processor", 2)
	require.NoError(t, err)
	cause := errors.New("second processor could not stop")
	c.run = func(ctx context.Context, args ...string) ([]byte, error) {
		if args[0] == "stop" {
			_, err := m.engine(ctx, args[:len(args)-1]...)
			return nil, errors.Join(cause, err)
		}
		return m.engine(ctx, args...)
	}
	require.ErrorIs(t, c.hold(ctx, vs, "stop", time.Minute), cause)
	for _, v := range vs {
		assert.True(t, m.states[v.id].Running)
	}
}

func TestCircuitAndNodeIdentity(t *testing.T) {
	e, _ := virtualFault(t, scriptAlloc)
	ctx := t.Context()
	vs, err := e.pool(ctx)
	require.NoError(t, err)
	p := &crashProxy{c: e.containers, scripts: vs, replaced: true}
	require.NoError(t, p.unchanged(ctx, e.clk.Now()))
	require.NoError(t, p.terminate(ctx, vs[0]))
	require.NoError(t, p.close(ctx))
	require.ErrorIs(t, p.count(e.r), errInvalid)
	x := Product{ID: idgen.NewString(), TenantID: idgen.NewString(), Version: 2}
	data := circuit{Msg: "脚本版本熔断打开", Time: e.clk.Now(), Product: x.ID, Tenant: x.TenantID, Version: x.Version}
	b, err := json.Marshal(data)
	require.NoError(t, err)
	require.Equal(t, []circuit{data}, parseCircuits(b, x))
	x.Version++
	require.Empty(t, parseCircuits(b, x))
	entries, err := e.containers.events(ctx, vs, x, e.clk.Now())
	require.NoError(t, err)
	require.Empty(t, entries)
	expiry, err := expiry("connector-load-1", []redis.Z{
		{Member: "connector-load-1-a1a1a1", Score: 1500},
		{Member: "connector-load-1-b2c3d4", Score: 2000},
		{Member: "connector-load-10-123456", Score: 3000},
	})
	require.NoError(t, err)
	require.Equal(t, int64(2000), expiry.UnixMilli())
}

// 水位与容器回滚的独立测试不需要运行业务副本。真实停机路径必须额外完成双副本验收。
func (e *experiment) waitOutage(ctx context.Context, until time.Time) error {
	return waitUntil(ctx, e.clk, until)
}

func (e *experiment) adapterCatchUp(ctx context.Context) error {
	if err := e.containers.outage(ctx, e.r, e.waitOutage); err != nil {
		return err
	}
	return e.catchUp(ctx)
}
