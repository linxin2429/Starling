package biz

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type poison struct {
	*fixture
	id uuid.UUID
}

func (p poison) Reply(ctx context.Context, r Reply) {
	if r.DeviceID == p.id {
		panic("不回显设备应答")
	}
	p.fixture.Reply(ctx, r)
}

func (poison) Decode(context.Context, ScriptRef, []ScriptInput) ([]ScriptOutput, error) {
	panic("不回显脚本")
}

func (poison) Lookup(context.Context, []DedupKey) ([]DedupHit, error) {
	panic("不回显缓存内容")
}

func TestSingleGroupPanicIsolation(t *testing.T) {
	t.Parallel()
	for _, script := range []bool{false, true} {
		h := newFixture(t)
		env := sampleEnv(h.p, "thing/property/post", postBody)
		if script {
			env = rawEnvelope(h.p)
			h.pipe.Scripts = poison{fixture: h}
		} else {
			h.pipe.Window = poison{fixture: h}
		}
		require.Equal(t, []Result{{"retry", ErrHandlerPanic}}, h.run(t, env))
		require.Empty(t, h.replies)
		require.Empty(t, h.events)
		require.Zero(t, h.pipe.load.tenant(h.p.Config.TenantID).active)
		require.Zero(t, h.pipe.load.active["p0"])
	}
}

func TestSingleScriptDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newFixture(t)
		h.pipe.Clock = clock.Real()
		h.freeze = make(chan struct{})
		start := h.pipe.Clock.Now()
		require.Equal(t, []Result{{Label: "deferred"}}, h.run(t, rawEnvelope(h.p)))
		require.Equal(t, scriptBudget, h.pipe.Clock.Since(start))
		require.Len(t, h.deferred, 1)
		require.Empty(t, h.replies)
		require.Zero(t, h.pipe.load.active["p0"])
	})
}

// splitScript 强制同一租户拆出的两次调用相互等待，单条的调用在另一批开始后触发 panic。
type splitScript struct {
	*fixture
	first, second chan struct{}
}

func (s splitScript) Decode(ctx context.Context, ref ScriptRef, in []ScriptInput) ([]ScriptOutput, error) {
	if len(in) == 1 {
		close(s.second)
		select {
		case <-s.first:
			panic("第二次解码失败")
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	close(s.first)
	select {
	case <-s.second:
		return s.fixture.Decode(ctx, ref, in)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestScriptBatchesProgressIndependently(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newFixture(t)
		h.pipe.Clock = clock.Real()
		h.pipe.Scripts = splitScript{h, make(chan struct{}), make(chan struct{})}
		envs := make([]Envelope, maxScriptInputs+1)
		for i := range envs {
			envs[i] = rawEnvelope(h.p)
		}
		r := h.run(t, envs...)
		for _, result := range r[:maxScriptInputs] {
			require.Equal(t, Result{Label: "ok"}, result)
		}
		require.Equal(t, Result{"retry", ErrHandlerPanic}, r[maxScriptInputs])
		require.Len(t, h.events, maxScriptInputs)
		require.Len(t, h.replies, maxScriptInputs)
		require.Zero(t, h.pipe.load.active["p0"])
	})
}

func TestPoisonMessage(t *testing.T) {
	t.Parallel()
	h := newFixture(t)
	bad := sampleEnv(h.p, "thing/property/post", postBody)
	h.pipe.Notify = poison{h, bad.DeviceID}
	h.pipe.Scripts = poison{h, bad.DeviceID}
	good := sampleEnv(h.p, "thing/property/post", postBody)
	out := h.run(t, bad, rawEnvelope(h.p), good)
	require.Equal(t, []Result{{"retry", ErrHandlerPanic}, {"retry", ErrHandlerPanic}, {Label: "ok"}}, out)
	require.Len(t, h.replies, 1)
	require.Equal(t, good.DeviceID, h.replies[0].DeviceID)
	require.Zero(t, h.pipe.load.tenant(h.p.Config.TenantID).active)
}

type tenantGroup struct {
	*fixture
	products map[string]Product
	fast     uuid.UUID
	ready    chan time.Duration
}

func (g tenantGroup) Resolve(context.Context, []string) (map[string]Product, map[string]error) {
	return g.products, nil
}

func (g tenantGroup) Decode(ctx context.Context, ref ScriptRef, in []ScriptInput) ([]ScriptOutput, error) {
	if ref.TenantID == g.fast {
		deadline, _ := ctx.Deadline()
		g.ready <- time.Until(deadline)
		return g.fixture.Decode(ctx, ref, in)
	}
	<-ctx.Done()
	return nil, ErrPoolUnavailable
}

func TestTenantDeadlineIsolation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newFixture(t)
		g := tenantGroup{fixture: h, products: make(map[string]Product), ready: make(chan time.Duration, 1)}
		batch := make([]Envelope, 0, 5)
		for _, key := range []string{"Product1", "Product2", "Product3", "Product4", "Product5"} {
			p := h.p
			p.Config.TenantID = idgen.New()
			p.Config.ProductID = idgen.New()
			g.products[key] = p
			g.fast = p.Config.TenantID
			e := rawEnvelope(p)
			e.ProductKey = key
			e.Topic = strings.Replace(e.Topic, "Product1", key, 1)
			batch = append(batch, e)
		}
		h.pipe.Products, h.pipe.Scripts = g, g
		h.pipe.Clock = clock.Real()
		result := h.run(t, batch...)
		require.Len(t, h.deferred, 4)
		require.Len(t, h.events, 1)
		require.Equal(t, "ok", result[4].Label)
		require.Equal(t, scriptBudget, <-g.ready)
	})
}
