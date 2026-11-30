package data

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// PasswordHashMetrics 记录 argon2id 计算的并发上限、并发数与耗时（Metrics 实现）。
type PasswordHashMetrics interface {
	PasswordHashMaxConcurrency(n int)
	PasswordHashBegin()
	PasswordHashEnd(op string, d time.Duration)
}

// PasswordHasher 实现 biz.PasswordHasher：pkg/crypto 的 argon2id 加并发信号量（设计第 14 节）。
// 每次计算约占用 m KiB 内存，信号量把并发限制在 password.max_concurrency；等待许可超过 password.queue_timeout
// 返回 biz.ErrUnavailable（防止内存耗尽），ctx 取消时返回 ctx 的错误。
type PasswordHasher struct {
	hasher  *crypto.PasswordHasher
	slots   chan struct{}
	timeout time.Duration
	clock   clock.Clock
	metrics PasswordHashMetrics
}

var _ biz.PasswordHasher = (*PasswordHasher)(nil)

// NewPasswordHasher 创建口令哈希适配器；maxConcurrency ≥ 1、queueTimeout > 0（conf 已校验）。metrics 可为 nil，
// 非 nil 时记录生效的并发上限。
func NewPasswordHasher(params crypto.PasswordParams, maxConcurrency int, queueTimeout time.Duration,
	clk clock.Clock, metrics PasswordHashMetrics,
) (*PasswordHasher, error) {
	if maxConcurrency < 1 || queueTimeout <= 0 {
		return nil, errors.New("iam: 口令哈希的并发上限须 ≥ 1、排队超时须为正数")
	}
	h, err := crypto.NewPasswordHasher(params)
	if err != nil {
		return nil, fmt.Errorf("iam: 创建口令哈希器: %w", err)
	}
	if metrics != nil {
		metrics.PasswordHashMaxConcurrency(maxConcurrency)
	}
	return &PasswordHasher{
		hasher: h, slots: make(chan struct{}, maxConcurrency), timeout: queueTimeout, clock: clk, metrics: metrics,
	}, nil
}

// acquire 等待一个计算许可；超时返回 biz.ErrUnavailable。
func (h *PasswordHasher) acquire(ctx context.Context) error {
	select {
	case h.slots <- struct{}{}:
		return nil
	default:
	}
	timer := h.clock.NewTimer(h.timeout)
	defer timer.Stop()
	select {
	case h.slots <- struct{}{}:
		return nil
	case <-timer.C():
		return biz.ErrUnavailable.WithMessage("口令计算繁忙，请稍后重试")
	case <-ctx.Done():
		return ctx.Err()
	}
}

// run 在许可内执行一次 argon2id 计算并记录指标。
func (h *PasswordHasher) run(ctx context.Context, op string, fn func() error) error {
	if err := h.acquire(ctx); err != nil {
		return err
	}
	defer func() { <-h.slots }()
	if h.metrics != nil {
		start := h.clock.Now()
		h.metrics.PasswordHashBegin()
		defer func() { h.metrics.PasswordHashEnd(op, h.clock.Since(start)) }()
	}
	return fn()
}

// Hash 实现 biz.PasswordHasher。
func (h *PasswordHasher) Hash(ctx context.Context, password string) (string, error) {
	var out string
	err := h.run(ctx, "hash", func() error {
		var err error
		out, err = h.hasher.Hash(password)
		return err
	})
	return out, err
}

// Verify 实现 biz.PasswordHasher。
func (h *PasswordHasher) Verify(ctx context.Context, password, encoded string) (bool, error) {
	var ok bool
	err := h.run(ctx, "verify", func() error {
		var err error
		ok, err = h.hasher.Verify(password, encoded)
		return err
	})
	return ok, err
}

// NeedsRehash 实现 biz.PasswordHasher。
func (h *PasswordHasher) NeedsRehash(encoded string) bool { return h.hasher.NeedsRehash(encoded) }
