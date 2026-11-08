package seed_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/seed"
	"github.com/dengxinlin/iot-platform/pkg/clock"
)

type step struct {
	name string
	deps []string
	err  error
	ran  *[]string
	clk  *clock.Fake
}

func (s step) Name() string        { return s.name }
func (s step) Description() string { return "测试步骤 " + s.name }
func (s step) DependsOn() []string { return s.deps }
func (s step) Run(_ context.Context, env *seed.Env) error {
	if s.ran != nil {
		*s.ran = append(*s.ran, s.name)
	}
	if s.clk != nil {
		s.clk.Advance(time.Second)
	}
	if env.DryRun {
		return nil
	}
	return s.err
}

func names(steps []seed.Step) []string {
	out := make([]string, 0, len(steps))
	for _, s := range steps {
		out = append(out, s.Name())
	}
	return out
}

func TestPlan(t *testing.T) {
	t.Parallel()
	reg, err := seed.NewRegistry(
		step{name: "demo-devices", deps: []string{"demo-products"}},
		step{name: "tenant"},
		step{name: "demo-products", deps: []string{"tenant"}},
		step{name: "dashboards"},
	)
	require.NoError(t, err)
	assert.Equal(t, []string{"demo-devices", "tenant", "demo-products", "dashboards"}, names(reg.Steps()))

	tests := []struct {
		name       string
		only, skip []string
		want       []string
		wantErr    bool
	}{
		{name: "全部按依赖排序", want: []string{"tenant", "demo-products", "demo-devices", "dashboards"}},
		{name: "only 带上依赖", only: []string{"demo-devices"}, want: []string{"tenant", "demo-products", "demo-devices"}},
		{name: "skip 叶子步骤", skip: []string{"dashboards"}, want: []string{"tenant", "demo-products", "demo-devices"}},
		{name: "skip 依赖", skip: []string{"tenant"}, wantErr: true},
		{name: "未知步骤", only: []string{"nope"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			plan, err := reg.Plan(tt.only, tt.skip)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, names(plan))
		})
	}
}

func TestRegistryErrors(t *testing.T) {
	t.Parallel()
	_, err := seed.NewRegistry(step{name: "Bad_Name"})
	require.Error(t, err)
	_, err = seed.NewRegistry(step{name: "a"}, step{name: "a"})
	require.Error(t, err)

	reg, err := seed.NewRegistry(step{name: "a", deps: []string{"missing"}})
	require.NoError(t, err)
	_, err = reg.Plan(nil, nil)
	require.ErrorContains(t, err, "missing")

	reg, err = seed.NewRegistry(step{name: "a", deps: []string{"b"}}, step{name: "b", deps: []string{"a"}})
	require.NoError(t, err)
	_, err = reg.Plan(nil, nil)
	require.ErrorContains(t, err, "环")
}

func TestRun(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC))
	var ran []string
	boom := errors.New("boom")
	plan := []seed.Step{
		step{name: "a", ran: &ran, clk: clk},
		step{name: "b", ran: &ran, err: boom},
		step{name: "c", ran: &ran},
	}
	res, err := seed.Run(t.Context(), plan, &seed.Env{Out: &bytes.Buffer{}, Clock: clk})
	require.ErrorIs(t, err, seed.ErrStepFailed)
	require.ErrorIs(t, err, boom)
	assert.Equal(t, []string{"a", "b"}, ran, "失败后停止")
	require.Len(t, res, 2)
	assert.Equal(t, time.Second, res[0].Duration)
	assert.NoError(t, res[0].Err)
	assert.ErrorIs(t, res[1].Err, boom)

	ran = nil
	res, err = seed.Run(t.Context(), plan, &seed.Env{Out: &bytes.Buffer{}, DryRun: true})
	require.NoError(t, err)
	assert.Len(t, res, 3)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = seed.Run(ctx, plan, &seed.Env{})
	require.ErrorIs(t, err, context.Canceled)
}
