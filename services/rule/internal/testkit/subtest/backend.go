// Package subtest 提供订阅领域和传输测试共同使用的可控单组存储。
package subtest

import (
	"context"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

// Backend 在内存中模拟事务提交，并允许测试在外部读取和提交之间注入撤权或故障。
type Backend struct {
	InternalOff, ExternalOff                atomic.Bool
	Clock                                   clock.Clock
	User, App                               biz.Actor
	Denied, Offline, RevokeOnCommit         atomic.Bool
	Orphan, Bytes, Released, Slots, Results atomic.Int64
	mu                                      sync.Mutex
	st                                      biz.Snapshot
	locators                                map[biz.Hash]biz.Ticket
}

// New 准备一个可消费的租户、订阅和应用。服务只通过领域端口使用测试后端。
func New(clk clock.Clock, n int64) (*Backend, *biz.Service) {
	tenant := idgen.NewString()
	user := biz.Actor{Tenant: tenant, ID: idgen.NewString()}
	app := biz.Actor{Tenant: tenant, ID: idgen.NewString(), KeyRef: idgen.NewString(), App: true, AppRevision: 1}
	b := &Backend{Clock: clk, User: user, App: app, locators: map[biz.Hash]biz.Ticket{}}
	now := clk.Now()
	sub := biz.Subscription{
		Creator: user.ID, ID: idgen.NewString(), DisplayName: "温度订阅", Enabled: true, Revision: 2,
		Sources: []biz.Source{{Kind: "PROPERTY", Product: idgen.NewString()}},
		Fields: []biz.Field{{
			SourcePath: "dp.temp",
			OutputName: "temp", Type: "DOUBLE", Precision: new(int32(1)), Unit: "℃",
		}},
		Created: now, Updated: now,
	}
	sub.Defaults()
	g := biz.Group{DisplayName: "组一", Creator: user.ID, Apps: []string{app.ID}, Start: "EARLIEST"}
	head := biz.Head{Tail: n, Floor: 1, Earliest: 1, LastIndex: now}
	if err := g.Initialize(head, now); err != nil {
		panic(err)
	}
	b.st = biz.Snapshot{Sub: sub, Head: head, Group: g, Leases: map[int64]biz.Lease{}, Entries: map[int64]biz.Entry{}}
	for pos := int64(1); pos <= n; pos++ {
		b.st.Entries[pos] = biz.Entry{
			Position: pos, Sequence: pos + 91, Ready: true, Action: idgen.NewString(),
			Created: now, Published: now, Expires: now.Add(2 * time.Hour),
		}
	}
	gate := biz.Gate{
		Internal: func(id string) bool { return id == tenant && !b.InternalOff.Load() },
		External: func(id string) bool { return id == tenant && !b.ExternalOff.Load() },
	}
	return b, biz.New(b, b, b, b, clk, b, gate)
}

// Command 构造与当前组修订匹配的调用。
func (b *Backend) Command(method string) biz.Command {
	b.mu.Lock()
	defer b.mu.Unlock()
	k := biz.Key{Tenant: b.User.Tenant, Subscription: b.st.Sub.ID, Group: b.st.Group.ID}
	return biz.Command{Query: biz.Query{Key: k, Method: method}, Actor: b.App, Revision: b.st.Group.Revision}
}

func (b *Backend) clone() biz.Snapshot {
	st := b.st
	st.Leases = maps.Clone(st.Leases)
	st.Entries = maps.Clone(st.Entries)
	st.Group.Apps = slices.Clone(st.Group.Apps)
	st.Gaps = slices.Clone(st.Gaps)
	return st
}

// Get 生成独立的只读快照。
func (b *Backend) Get(_ context.Context, q biz.Query) (*biz.Snapshot, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if q.Key.Tenant != b.User.Tenant || q.Key.Subscription != b.st.Sub.ID ||
		(q.Key.Group != "" && q.Key.Group != b.st.Group.ID) {
		return nil, biz.ErrNotFound
	}
	st := b.clone()
	return &st, nil
}

// List 为分页测试提供两行结果，第二行拥有不同且更小的排序键。
func (b *Backend) List(_ context.Context, q biz.ListQuery) (biz.Page, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	page := biz.Page{Total: 2}
	for i := int64(0); i < 2; i++ {
		if i < q.Offset || (i == 0 && q.BeforeID != "") {
			continue
		}
		st := b.clone()
		created := st.Sub.Created.Add(-time.Duration(i) * time.Second)
		st.Sub.Created, st.Group.Created = created, created
		if i == 1 {
			st.Sub.ID, st.Group.ID = idgen.NewString(), idgen.NewString()
		}
		switch q.Kind {
		case "subscriptions":
			page.Subscriptions = append(page.Subscriptions, st.Sub)
		case "groups":
			page.Groups = append(page.Groups, st.View())
		case "gaps":
			page.Gaps = append(page.Gaps, biz.Gap{
				Span: biz.Span{From: i + 1, Through: i + 1}, Cause: biz.GapAge,
				Created: created, Generation: 1, ID: idgen.NewString(),
			})
		}
	}
	return page, nil
}

// Commit 应用回调。不满足条件时丢弃副本。
func (b *Backend) Commit(_ context.Context, c biz.Command,
	apply func(*biz.Snapshot) (biz.Reply, error),
) (biz.Reply, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.clone()
	r, err := apply(&st)
	if err != nil {
		return biz.Reply{}, err
	}
	if c.Method == "open" {
		st.Ticket = biz.Ticket{}
	}
	b.st = st
	if b.RevokeOnCommit.Load() {
		b.Denied.Store(true)
	}
	return r, nil
}

// Missing 记录单点永久损失。
func (b *Backend) Missing(_ context.Context, _ biz.Key, e biz.Entry, c biz.GapCause) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.st.Gaps = append(b.st.Gaps, biz.Gap{
		ID: idgen.NewString(), Span: biz.Span{From: e.Position, Through: e.Position},
		Cause: c, Generation: b.st.Group.Generation,
	})
	return nil
}

// Release 统计对已撤权应用的主动回收。
func (b *Backend) Release(_ context.Context, _ biz.Key, _ biz.Actor, revoked biz.Revocation) error {
	if revoked.Leases {
		b.Released.Add(1)
	}
	return nil
}

// Acquire 占用一个测试槽位。
func (b *Backend) Acquire(context.Context, biz.Key, biz.Actor, string, time.Time) (string, error) {
	b.Slots.Add(1)
	return idgen.NewString(), nil
}

// Return 归还槽位。
func (b *Backend) Return(context.Context, biz.Key, string) error {
	b.Slots.Add(-1)
	return nil
}

// Put 登记票据摘要。
func (b *Backend) Put(_ context.Context, t biz.Ticket) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.locators[t.Token] = t
	return nil
}

// Find 定位已签发的票据。
func (b *Backend) Find(_ context.Context, h biz.Hash) (string, string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	t, ok := b.locators[h]
	if !ok {
		return "", "", biz.ErrTicket
	}
	return t.Key.Tenant, t.ID, nil
}

// Valid 反映本次校验后是否发生撤权。
func (b *Backend) Valid() bool { return !b.Denied.Load() }

// CanDispatch 检查测试凭据。
func (b *Backend) CanDispatch() bool { return b.Valid() }

// Check 为主体固定授权代次。
func (b *Backend) Check(_ context.Context, a biz.Actor, _ []string) (biz.Permit, error) {
	if !b.Valid() {
		return biz.Permit{}, biz.ErrDenied
	}
	a.Epochs = biz.Epochs{Tenant: 7, Principal: 9, Grant: 11}
	return biz.Permit{Actor: a, Check: b}, nil
}

// Resolve 可单独模拟来源撤销、依赖不可用或大载荷。
func (b *Backend) Resolve(_ context.Context, _ biz.Key, e biz.Entry, _ bool) (biz.Evidence, error) {
	if b.Offline.Load() {
		return biz.Evidence{}, biz.ErrUnavailable
	}
	if b.Orphan.Load() == e.Position {
		return biz.Evidence{Cause: biz.GapRevoked}, nil
	}
	payload := []byte(`{"temp":19.5}`)
	if size := b.Bytes.Load(); size > 0 {
		payload = make([]byte, size)
	}
	return biz.Evidence{Delivery: biz.Delivery{
		Position: e.Position, MessageID: e.Action, EventTime: e.Created, PublishTime: e.Published,
		ContentType: "application/json", Payload: payload, Schema: 1,
	}, Origin: b, Expires: b.Clock.Now().Add(time.Second)}, nil
}

// SubRequest 接收操作指标。
func (*Backend) SubRequest(context.Context, string, string) {}

// SubReceipt 统计逐条确认结果。
func (b *Backend) SubReceipt(context.Context, string) { b.Results.Add(1) }
