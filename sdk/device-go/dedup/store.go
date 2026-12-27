// Package dedup 保存一台设备十分钟内的下行执行记录。
// 一个文件只应供一个设备客户端使用，同一进程的并发访问由 Store 内部串行化。
package dedup

import (
	"bytes"
	"container/list"
	"context"
	"errors"
	"sync"
	"time"
)

// Key 唯一标识一个请求。相同数字 ID 可以用于不同方法。
type Key struct {
	Method, ID string
}

// Status 是执行记录的状态。
type Status int

const (
	// New 表示本次取得执行权。
	New Status = iota
	// Executing 表示同一请求正在排队或执行。
	Executing
	// Completed 表示执行已经结束，应复用首次应答。
	Completed
	// Interrupted 表示上次进程在保存执行结果前已经退出，不可重新执行。
	Interrupted
)

// Entry 保存去重状态与首次应答的独立副本。
type Entry struct {
	Status Status
	Reply  []byte
}

// Store 支持并发访问。调用方在 New 或 Begin 出错后调用一次 Complete。
type Store interface {
	// Begin 原子地判定重复并登记执行开始，durable 要求先持久化再取得执行权。
	Begin(ctx context.Context, key Key, durable bool) (Entry, error)
	// Complete 保存真实应答，返回因容量被淘汰的键。即使持久化失败也必须保存内存结果。
	Complete(ctx context.Context, key Key, reply []byte, durable bool) ([]Key, error)
	// Close 释放文件资源。
	Close() error
}

const lifetime = 10 * time.Minute

var errClosed = errors.New("dedup: 存储已关闭")

type record struct {
	key     Key
	entry   Entry
	first   time.Time
	durable bool
	onDisk  Status
}

// Cache 按首次到达时间清理和淘汰记录。正在执行的记录不会被淘汰。
type Cache struct {
	mu                                sync.Mutex
	records                           map[Key]*list.Element
	order                             list.List
	countLimit, byteLimit, totalBytes int
	journal                           *journal
	closed                            bool
}

// Option 是去重存储的可选配置。
type Option func(*Cache)

// WithLimits 指定最大条数与应答总字节数。非正值保留默认值。
func WithLimits(entries, size int) Option {
	return func(c *Cache) {
		if entries > 0 {
			c.countLimit = entries
		}
		if size > 0 {
			c.byteLimit = size
		}
	}
}

// NewMemory 创建按需分配的内存存储，默认保存 4096 条记录和 4 MiB 的应答。
func NewMemory(opts ...Option) *Cache {
	c := &Cache{countLimit: 4096, byteLimit: 4 << 20}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// Begin 查询记录，或在首次收到请求时登记开始。文件落盘失败也会保留内存中的执行权。
func (c *Cache) Begin(ctx context.Context, k Key, durable bool) (Entry, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return Entry{}, errClosed
	}
	now := time.Now()
	c.expire(now)
	if e := c.records[k]; e != nil {
		r := item(e)
		return Entry{Status: r.entry.Status, Reply: bytes.Clone(r.entry.Reply)}, nil
	}
	r := &record{key: k, first: now, durable: durable, entry: Entry{Status: Executing}}
	c.insert(r)
	if err := ctx.Err(); err != nil {
		return Entry{}, err
	}
	return Entry{Status: New}, c.save(r)
}

// Complete 先记住应答，再写文件。落盘失败后同一进程仍然可以重发应答。
func (c *Cache) Complete(ctx context.Context, k Key, reply []byte, durable bool) ([]Key, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errClosed
	}
	c.expire(time.Now())
	e := c.records[k]
	if e == nil || item(e).entry.Status != Executing {
		return nil, errors.New("dedup: 没有执行中的记录")
	}
	r := item(e)
	r.entry = Entry{Status: Completed, Reply: bytes.Clone(reply)}
	r.durable = r.durable || durable
	c.totalBytes += len(reply)
	err := ctx.Err()
	if err == nil {
		err = c.save(r)
	}
	return c.evict(), err
}

func (c *Cache) save(r *record) error {
	if !r.durable || c.journal == nil {
		return nil
	}
	if err := c.journal.append(r); err != nil {
		return err
	}
	r.onDisk = r.entry.Status
	if c.journal.offset > rotateSize {
		return c.rewrite()
	}
	return nil
}

// Close 关闭存储，重复调用没有副作用。
func (c *Cache) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	if c.journal != nil {
		return c.journal.close()
	}
	return nil
}

func item(e *list.Element) *record { return e.Value.(*record) } //nolint:errcheck // 只有 insert 会向本链表写入 *record。

func (c *Cache) insert(r *record) {
	if c.records == nil {
		c.records = make(map[Key]*list.Element)
	}
	c.records[r.key] = c.order.PushBack(r)
	c.totalBytes += len(r.entry.Reply)
}

func (c *Cache) remove(e *list.Element) {
	r := item(e)
	c.totalBytes -= len(r.entry.Reply)
	delete(c.records, r.key)
	c.order.Remove(e)
}

func (c *Cache) expire(now time.Time) {
	for e := c.order.Front(); e != nil; {
		next := e.Next()
		r := item(e)
		if now.Sub(r.first) < lifetime {
			break
		}
		if r.entry.Status != Executing {
			c.remove(e)
		}
		e = next
	}
}

func (c *Cache) evict() []Key {
	var keys []Key
	e := c.order.Front()
	for e != nil && (len(c.records) > c.countLimit || c.totalBytes > c.byteLimit) {
		next := e.Next()
		if r := item(e); r.entry.Status == Completed {
			keys = append(keys, r.key)
			c.remove(e)
		}
		e = next
	}
	return keys
}
