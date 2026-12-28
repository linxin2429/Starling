package testutil

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// Memory 供单线程业务测试使用，保存同一租户的不可变快照。事务失败时还原原状态。
type Memory struct {
	Tenant                     string
	Block                      biz.Holds
	AuditError, ReferenceError error
	Calls                      map[string]biz.Request
	Audits                     []biz.Audit
	Usage                      map[string]int
	Configs                    map[string]biz.Resource
	Versions                   map[string]biz.Release
	Keys                       map[string]biz.KeyState
	Cursors                    map[string]biz.Cursor
	Fences                     map[string]biz.Fence
	Signals                    map[string]biz.StoredSignal
	Instances                  map[string]biz.Incident
	History                    []biz.Record
	Changes                    [][]byte
	Queue                      map[string]biz.Work
	Candidates                 map[string]biz.Candidate
	Timers                     map[string]biz.Timer
	Buckets                    map[string]biz.Bucket
	Notices                    map[string]biz.Notification
	Exports                    map[string]biz.Task
	Review                     map[string]bool
}

func newMemory(tenant string) *Memory {
	return &Memory{
		Tenant: tenant, Calls: map[string]biz.Request{}, Usage: map[string]int{},
		Configs: map[string]biz.Resource{}, Versions: map[string]biz.Release{}, Keys: map[string]biz.KeyState{},
		Cursors: map[string]biz.Cursor{}, Fences: map[string]biz.Fence{}, Signals: map[string]biz.StoredSignal{},
		Instances: map[string]biz.Incident{}, Queue: map[string]biz.Work{}, Candidates: map[string]biz.Candidate{},
		Timers: map[string]biz.Timer{}, Buckets: map[string]biz.Bucket{}, Notices: map[string]biz.Notification{},
		Exports: map[string]biz.Task{}, Review: map[string]bool{},
	}
}

func clone[T any](v T) T {
	b, err := biz.Snapshot(v)
	if err != nil {
		panic(err)
	}
	var out T
	if err := biz.Restore(b, &out); err != nil {
		panic(err)
	}
	return out
}

func index(id string, rev int64) string { return fmt.Sprintf("%s:%d", id, rev) }

func lookup[T any](rows map[string]T, id string) (T, error) {
	v, ok := rows[id]
	if !ok {
		return v, biz.ErrNotFound
	}
	return v, nil
}

func order[T any](rows map[string]T) []string { return slices.Sorted(maps.Keys(rows)) }

// InTx 只复制可变索引，事务失败时恢复原树，确保失败审计不会发布半成品。
func (m *Memory) InTx(ctx context.Context, tenant string, fn func(context.Context) error) error {
	if tenant != m.Tenant {
		return biz.ErrDenied
	}
	saved := *m
	m.Calls, m.Usage = maps.Clone(m.Calls), maps.Clone(m.Usage)
	m.Configs, m.Versions = maps.Clone(m.Configs), maps.Clone(m.Versions)
	m.Keys, m.Cursors = maps.Clone(m.Keys), maps.Clone(m.Cursors)
	m.Fences, m.Signals = maps.Clone(m.Fences), maps.Clone(m.Signals)
	m.Instances, m.Queue = maps.Clone(m.Instances), maps.Clone(m.Queue)
	m.Candidates, m.Timers = maps.Clone(m.Candidates), maps.Clone(m.Timers)
	m.Buckets, m.Notices = maps.Clone(m.Buckets), maps.Clone(m.Notices)
	m.Exports, m.Review = maps.Clone(m.Exports), maps.Clone(m.Review)
	if err := fn(ctx); err != nil {
		*m = saved
		return err
	}
	return nil
}

func (*Memory) requestKey(c biz.Command) string { return c.Method + ":" + c.RequestID }

// FindRequest 返回首次调用登记的摘要。
func (m *Memory) FindRequest(_ context.Context, c biz.Command, _ time.Time) (*biz.Request, error) {
	v, ok := m.Calls[m.requestKey(c)]
	if !ok {
		return nil, nil
	}
	return &v, nil
}

// StartRequest 同一方法仅接收一次完整请求。
func (m *Memory) StartRequest(ctx context.Context, c biz.Command, at time.Time) (*biz.Request, error) {
	return m.FindRequest(ctx, c, at)
}

// FinishRequest 登记幂等响应与敏感标志。
func (m *Memory) FinishRequest(_ context.Context, c biz.Command, b []byte) error {
	m.Calls[m.requestKey(c)] = biz.Request{Actor: c.Actor, Digest: c.Digest, Sensitive: c.Sensitive, Body: b}
	return nil
}

// RecordAudit 注入审计失败用于核实回滚。
func (m *Memory) RecordAudit(_ context.Context, a biz.Audit) error {
	m.Audits = append(m.Audits, a)
	return m.AuditError
}

// Resource 读取一份草稿副本。
func (m *Memory) Resource(_ context.Context, k biz.ResourceKind, id string, _ biz.Lock) (biz.Resource, error) {
	v, ok := m.Configs[id]
	if !ok || v.Kind != k {
		return biz.Resource{}, biz.ErrNotFound
	}
	return clone(v), nil
}

// Resources 保留种类和平台授权过滤。
func (m *Memory) Resources(_ context.Context, k biz.ResourceKind, _ listing.Query, security bool,
) (biz.Page[biz.Resource], error) {
	var p biz.Page[biz.Resource]
	for _, id := range order(m.Configs) {
		v := m.Configs[id]
		if !v.Deleted && v.Kind == k && (security || v.Spec.Kind != biz.Platform) {
			p.Rows = append(p.Rows, v)
		}
	}
	p.Total = int64(len(p.Rows))
	return p, nil
}

// SaveResource 拒绝冲突的首存。
func (m *Memory) SaveResource(_ context.Context, v biz.Resource, _ string, create bool) error {
	if _, ok := m.Configs[v.ID]; ok == create {
		return biz.ErrConflict
	}
	m.Configs[v.ID] = clone(v)
	return nil
}

// CheckReferences 用显式错误模拟引用仍在使用。
func (m *Memory) CheckReferences(context.Context, biz.Resource) error { return m.ReferenceError }

// Release 用业务对象及修订定位配置。
func (m *Memory) Release(_ context.Context, k biz.ResourceKind, id string, rev int64) (biz.Release, error) {
	v, ok := m.Versions[index(id, rev)]
	if !ok || v.Kind != k {
		return biz.Release{}, biz.ErrNotFound
	}
	return clone(v), nil
}

// SaveRelease 只允许一次首次创建。
func (m *Memory) SaveRelease(_ context.Context, v biz.Release, _ string, create bool) error {
	id := index(v.ResourceID, v.Revision)
	if _, ok := m.Versions[id]; ok == create {
		return biz.ErrConflict
	}
	m.Versions[id] = clone(v)
	return nil
}

// AtSchedule 查找历史最近生效的值班表。
func (m *Memory) AtSchedule(_ context.Context, id string, at time.Time) (biz.Release, error) {
	var active biz.Release
	for key := range m.Versions {
		r := m.Versions[key]
		if r.ResourceID == id && !r.EffectiveAt.After(at) && r.Revision > active.Revision {
			active = r
		}
	}
	if active.Revision == 0 {
		return active, biz.ErrNotFound
	}
	return active, nil
}

// AdjustUsage 事务内复核租户配额。
func (m *Memory) AdjustUsage(_ context.Context, key string, delta, limit int) error {
	total := m.Usage[key] + delta
	if total < 0 || total > limit {
		return biz.ErrQuota
	}
	m.Usage[key] = total
	return nil
}

// ActiveCount 统计本策略的活动实例。
func (m *Memory) ActiveCount(_ context.Context, id string) (int64, error) {
	var n int64
	for key := range m.Instances {
		v := m.Instances[key]
		if v.PolicyID == id && v.IsActive() {
			n++
		}
	}
	return n, nil
}

// LockKey 按完整去重元组定位活动键。
func (m *Memory) LockKey(_ context.Context, v biz.KeyState) (biz.KeyState, error) {
	for key := range m.Keys {
		k := m.Keys[key]
		if k.PolicyID == v.PolicyID && k.Object.Key() == v.Object.Key() && bytes.Equal(k.Tuple, v.Tuple) {
			return k, nil
		}
	}
	v.ID = idgen.NewString()
	m.Keys[v.ID] = v
	return v, nil
}

// Key 读取指定活动键。
func (m *Memory) Key(_ context.Context, id string, _ biz.Lock) (biz.KeyState, error) {
	return lookup(m.Keys, id)
}

// SaveKey 保存本轮占用。
func (m *Memory) SaveKey(_ context.Context, k biz.KeyState) error { m.Keys[k.ID] = k; return nil }

// HasCursor 只读检查本键在指定修订是否已有连续前缀或暂存信号。
func (m *Memory) HasCursor(_ context.Context, key string, rev int64) (bool, error) {
	for id := range m.Cursors {
		c := m.Cursors[id]
		if c.KeyID == key && c.Revision == rev {
			return true, nil
		}
	}
	return false, nil
}

// LockCursor 每个版本单独维护从一开始的序列。
func (m *Memory) LockCursor(_ context.Context, key string, rev int64) (biz.Cursor, error) {
	for id := range m.Cursors {
		c := m.Cursors[id]
		if c.KeyID == key && c.Revision == rev {
			return c, nil
		}
	}
	c := biz.Cursor{ID: idgen.NewString(), KeyID: key, Revision: rev, Next: 1}
	m.Cursors[c.ID] = c
	return c, nil
}

// SaveCursor 更新下一期待序列。
func (m *Memory) SaveCursor(_ context.Context, c biz.Cursor) error { m.Cursors[c.ID] = c; return nil }

// CursorNext 返回缺号处持久记录及冻结的旧代末号。
func (m *Memory) CursorNext(ctx context.Context, id string) (biz.Position, error) {
	c, ok := m.Cursors[id]
	if !ok {
		return biz.Position{}, biz.ErrNotFound
	}
	p := biz.Position{Cursor: c, Key: m.Keys[c.KeyID]}
	var err error
	p.Fence, err = m.Fence(ctx, c.KeyID, c.Revision)
	if err != nil {
		return p, err
	}
	for key := range m.Signals {
		s := m.Signals[key]
		if s.CursorID == id && s.Result.Outcome == biz.Buffered {
			p.Waiting = true
			if s.Signal.Sequence == c.Next {
				p.Pending = &s
			}
		}
	}
	return p, nil
}

// SealCursor 终止不兼容的旧代。
func (m *Memory) SealCursor(ctx context.Context, c biz.Cursor, through int64, _ string) error {
	c.Next = through + 1
	return m.SaveCursor(ctx, c)
}

// SaveFence 固定交接边界。
func (m *Memory) SaveFence(_ context.Context, f biz.Fence) error {
	m.Fences[index(f.KeyID, f.Previous)] = f
	return nil
}

// Fence 返回旧代对应的可选交接条件。
func (m *Memory) Fence(_ context.Context, id string, rev int64) (*biz.Fence, error) {
	f, ok := m.Fences[index(id, rev)]
	if !ok {
		return nil, nil
	}
	return &f, nil
}

// AllFenced 核查全部已知键都已完成交接。
func (m *Memory) AllFenced(_ context.Context, r biz.Release) (bool, error) {
	for id := range m.Cursors {
		c := m.Cursors[id]
		if c.Revision == r.Previous && m.Keys[c.KeyID].PolicyID == r.ResourceID {
			f, ok := m.Fences[index(c.KeyID, c.Revision)]
			if !ok || f.Next != r.Revision || f.Final < c.Next-1 {
				return false, biz.ErrHistory
			}
		}
	}
	for k := range m.Fences {
		f := m.Fences[k]
		if f.PolicyID == r.ResourceID && f.Next == r.Revision && !f.Done {
			return false, nil
		}
	}
	return true, nil
}

// Signal 以动作读取唯一受理终态。
func (m *Memory) Signal(_ context.Context, id string) (biz.StoredSignal, error) {
	return lookup(m.Signals, id)
}

// Duplicate 同时检查本序号和本动作。
func (m *Memory) Duplicate(_ context.Context, id string, s biz.Signal) (*biz.StoredSignal, error) {
	for key := range m.Signals {
		old := m.Signals[key]
		if key == s.ActionID || id == old.CursorID && old.Signal.Sequence == s.Sequence {
			return &old, nil
		}
	}
	return nil, nil
}

// SaveSignal 冻结原始动作。
func (m *Memory) SaveSignal(_ context.Context, v biz.StoredSignal, _ bool) error {
	m.Signals[v.Signal.ActionID] = v
	return nil
}

// Waiting 仅统计尚未执行的信号。
func (m *Memory) Waiting(_ context.Context, id string) (int, error) {
	n := 0
	for key := range m.Signals {
		s := m.Signals[key]
		if s.CursorID == id && s.Result.Outcome == biz.Buffered {
			n++
		}
	}
	return n, nil
}

// AwakenSignals 唤醒等待当前策略的游标。
func (m *Memory) AwakenSignals(ctx context.Context, id string, at time.Time) error {
	for key := range m.Signals {
		s := m.Signals[key]
		if s.Signal.PolicyID == id && s.Result.Outcome == biz.Buffered {
			if err := m.Enqueue(ctx, biz.Gap, s.CursorID, s.Signal.PolicyRevision, at); err != nil {
				return err
			}
		}
	}
	return nil
}

// StopPolicy 冻结仍活跃的本策略实例。
func (m *Memory) StopPolicy(ctx context.Context, id string, _ time.Time) error {
	var ids []string
	for key := range m.Instances {
		v := m.Instances[key]
		if v.PolicyID == id && v.IsActive() {
			ids = append(ids, key)
		}
	}
	return m.MarkReview(ctx, ids, biz.Revoked)
}
