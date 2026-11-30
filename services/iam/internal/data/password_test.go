package data

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// hashMetrics 记录 argon2id 指标调用。
type hashMetrics struct {
	mu       sync.Mutex
	limit    int
	inflight int
	ops      []string
}

func (m *hashMetrics) PasswordHashMaxConcurrency(n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.limit = n
}

func (m *hashMetrics) PasswordHashBegin() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inflight++
}

func (m *hashMetrics) PasswordHashEnd(op string, _ time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inflight--
	m.ops = append(m.ops, op)
}

func newTestHasher(t *testing.T, concurrency int, m PasswordHashMetrics) (*PasswordHasher, *clock.Fake) {
	t.Helper()
	clk := clock.NewFake(testStart)
	h, err := NewPasswordHasher(crypto.DefaultPasswordParams(), concurrency, 2*time.Second, clk, m)
	require.NoError(t, err)
	return h, clk
}

func TestPasswordHasherRoundTrip(t *testing.T) {
	t.Parallel()
	m := &hashMetrics{}
	h, _ := newTestHasher(t, 2, m)
	ctx := t.Context()
	encoded, err := h.Hash(ctx, "Correct-Horse-42")
	require.NoError(t, err)
	assert.Contains(t, encoded, "$argon2id$")
	ok, err := h.Verify(ctx, "Correct-Horse-42", encoded)
	require.NoError(t, err)
	assert.True(t, ok)
	ok, err = h.Verify(ctx, "wrong", encoded)
	require.NoError(t, err)
	assert.False(t, ok)
	_, err = h.Verify(ctx, "x", "not-a-hash")
	require.ErrorIs(t, err, crypto.ErrPasswordHashMalformed)
	assert.False(t, h.NeedsRehash(encoded))
	assert.True(t, h.NeedsRehash("not-a-hash"))
	assert.Equal(t, []string{"hash", "verify", "verify", "verify"}, m.ops)
	assert.Zero(t, m.inflight)
	assert.Equal(t, 2, m.limit, "创建时记录生效的并发上限")

	noMetrics, _ := newTestHasher(t, 1, nil)
	_, err = noMetrics.Hash(ctx, "x")
	require.NoError(t, err, "没有指标端口时照常计算")
	var nilMetrics *Metrics
	withNil, _ := newTestHasher(t, 1, nilMetrics)
	_, err = withNil.Hash(ctx, "x")
	require.NoError(t, err, "nil *Metrics 安全")
}

func TestPasswordHasherQueueTimeout(t *testing.T) {
	t.Parallel()
	h, clk := newTestHasher(t, 1, nil)
	h.slots <- struct{}{} // 占满并发许可
	done := make(chan error, 1)
	go func() {
		_, err := h.Hash(context.Background(), "x")
		done <- err
	}()
	require.Eventually(t, func() bool { return clk.Waiters() == 1 }, 5*time.Second, time.Millisecond)
	clk.Advance(2 * time.Second)
	err := <-done
	require.ErrorIs(t, err, biz.ErrUnavailable, "排队超过 2 秒返回 UNAVAILABLE")

	<-h.slots // 释放许可后恢复
	_, err = h.Hash(context.Background(), "x")
	require.NoError(t, err)
}

func TestPasswordHasherWaitsForSlot(t *testing.T) {
	t.Parallel()
	h, clk := newTestHasher(t, 1, nil)
	h.slots <- struct{}{}
	done := make(chan error, 1)
	go func() {
		_, err := h.Verify(context.Background(), "x", "not-a-hash")
		done <- err
	}()
	require.Eventually(t, func() bool { return clk.Waiters() == 1 }, 5*time.Second, time.Millisecond)
	<-h.slots // 超时前释放许可
	require.ErrorIs(t, <-done, crypto.ErrPasswordHashMalformed, "拿到许可后执行校验")
}

func TestPasswordHasherContextCanceled(t *testing.T) {
	t.Parallel()
	h, _ := newTestHasher(t, 1, nil)
	h.slots <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := h.Hash(ctx, "x")
	require.ErrorIs(t, err, context.Canceled)
}

func TestNewPasswordHasherValidation(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(testStart)
	_, err := NewPasswordHasher(crypto.DefaultPasswordParams(), 0, time.Second, clk, nil)
	require.Error(t, err)
	_, err = NewPasswordHasher(crypto.DefaultPasswordParams(), 1, 0, clk, nil)
	require.Error(t, err)
	_, err = NewPasswordHasher(crypto.PasswordParams{}, 1, time.Second, clk, nil)
	require.Error(t, err, "参数低于安全下限")
}
