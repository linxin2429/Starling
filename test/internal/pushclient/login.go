package pushclient

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// Refresh 通过登录会话当前的 refresh token 换取新令牌，并保存轮换后的 refresh token。
// 一个登录会话只调用一个回调，同一时间至多有一次调用。
type Refresh func(context.Context) (access string, err error)

type token struct {
	access     string
	generation uint64
}

// Login 由同一次登录建立的全部连接共享，包括 SSE 与 WebSocket。
// 以代数比较先后，避免 JWT 的 iat 时间精度或本地时钟影响并发判断。
type Login struct {
	mu      sync.Mutex
	current token
	refresh Refresh
	wait    chan struct{}
	done    chan struct{}
	err     error
}

// NewLogin 用首次登录成功的 access token 建立共享登录状态。
func NewLogin(access string, refresh Refresh) *Login {
	return &Login{current: token{access: access}, refresh: refresh, done: make(chan struct{})}
}

func (l *Login) stop(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err == nil {
		l.err = err
		close(l.done)
	}
}

func (l *Login) latest() (token, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.current, l.err
}

// renew 只有仍在使用最新一代令牌的连接才发起刷新，等待者可以独立取消。
func (l *Login) renew(ctx context.Context, submitted token) (token, error) {
	for {
		l.mu.Lock()
		if l.err != nil || submitted.generation < l.current.generation || ctx.Err() != nil {
			t, err := l.current, l.err
			l.mu.Unlock()
			return t, errors.Join(err, ctx.Err())
		}
		if wait := l.wait; wait != nil {
			l.mu.Unlock()
			select {
			case <-ctx.Done():
				return token{}, ctx.Err()
			case <-l.done:
			case <-wait:
			}
			continue
		}
		l.wait = make(chan struct{})
		l.mu.Unlock()
		return l.rotate(ctx)
	}
}

func (l *Login) rotate(ctx context.Context) (token, error) {
	var access string
	var err error
	if l.refresh != nil {
		access, err = l.refresh(ctx)
	}
	if err == nil && access == "" {
		err = errors.New("push: 缺少刷新凭据")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	close(l.wait)
	l.wait = nil
	if l.err != nil {
		return token{}, l.err
	}
	if err != nil {
		if ctx.Err() != nil {
			return token{}, ctx.Err()
		}
		l.err = fmt.Errorf("push: 刷新失败，需重新登录: %w", err)
		close(l.done)
		return token{}, l.err
	}
	l.current = token{access: access, generation: l.current.generation + 1}
	return l.current, nil
}
