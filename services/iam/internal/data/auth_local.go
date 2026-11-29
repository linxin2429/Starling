package data

import (
	"container/list"
	"sync"
	"time"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// LocalFailures 实现 biz.LocalFailureCounter：Valkey 不可用时的进程内失败计数，只用于验证码判定（锁定由库内
// locked_until 保证）。键与 Valkey 相同（subjectKey：存在与不存在的租户对称），窗口语义相同（首次失败起
// window 内累计）；按 LRU 保留至多 capacity 个键。可并发使用。
type LocalFailures struct {
	ls       *LoginState
	capacity int
	clk      clock.Clock

	mu    sync.Mutex
	order *list.List               // 元素为 *authLocalEntry，表头为最近使用
	items map[string]*list.Element // subjectKey → 链表元素
}

var _ biz.LocalFailureCounter = (*LocalFailures)(nil)

// authLocalEntry 是一个主体的失败计数窗口。
type authLocalEntry struct {
	key         string
	count       int
	windowStart time.Time
	window      time.Duration
}

// NewLocalFailures 创建进程内失败计数；capacity 为键数上限（≥ 1）。
func NewLocalFailures(ls *LoginState, capacity int, clk clock.Clock) *LocalFailures {
	return &LocalFailures{
		ls: ls, capacity: max(capacity, 1), clk: clk, order: list.New(), items: map[string]*list.Element{},
	}
}

// live 返回 key 在 now 时刻未过期的条目并标记为最近使用；过期条目被删除。调用方须持有 mu。
func (l *LocalFailures) live(key string, now time.Time) *authLocalEntry {
	el, ok := l.items[key]
	if !ok {
		return nil
	}
	e, _ := el.Value.(*authLocalEntry)
	if !now.Before(e.windowStart.Add(e.window)) {
		l.order.Remove(el)
		delete(l.items, key)
		return nil
	}
	l.order.MoveToFront(el)
	return e
}

// Failures 实现 biz.LocalFailureCounter。
func (l *LocalFailures) Failures(s biz.LoginSubject) int {
	key := l.ls.subjectKey(s)
	l.mu.Lock()
	defer l.mu.Unlock()
	if e := l.live(key, l.clk.Now()); e != nil {
		return e.count
	}
	return 0
}

// AddFailure 实现 biz.LocalFailureCounter：窗口外（或首次）从 1 开始并以当前时间作为窗口起点。
func (l *LocalFailures) AddFailure(s biz.LoginSubject, window time.Duration) int {
	key := l.ls.subjectKey(s)
	now := l.clk.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	if e := l.live(key, now); e != nil {
		e.count++
		return e.count
	}
	l.items[key] = l.order.PushFront(&authLocalEntry{key: key, count: 1, windowStart: now, window: window})
	for l.order.Len() > l.capacity {
		oldest := l.order.Back()
		e, _ := l.order.Remove(oldest).(*authLocalEntry)
		delete(l.items, e.key)
	}
	return 1
}

// ClearFailures 实现 biz.LocalFailureCounter。
func (l *LocalFailures) ClearFailures(s biz.LoginSubject) {
	key := l.ls.subjectKey(s)
	l.mu.Lock()
	defer l.mu.Unlock()
	if el, ok := l.items[key]; ok {
		l.order.Remove(el)
		delete(l.items, key)
	}
}
