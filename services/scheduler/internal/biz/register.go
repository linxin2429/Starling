package biz

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/quota"
)

// RegisterOptions 是登记和取消共用的事务依赖及每次调用的并行上限。
type RegisterOptions struct {
	Tx          Transactor
	Repo        TimerRepo
	Index       NearIndex
	Metrics     OperationMetrics
	Clock       clock.Clock
	IDs         idgen.Generator
	Logger      *slog.Logger
	Quota       int64
	Parallelism int
}

// Registrar 在每个租户的事务内合并同一身份的操作。
type Registrar struct {
	opts  RegisterOptions
	quota timerQuota
}

// NewRegistrar 创建进程内共享的登记用例和配额计数器。
func NewRegistrar(o RegisterOptions) *Registrar {
	return &Registrar{opts: o, quota: timerQuota{
		clock: o.Clock, repo: o.Repo, logger: o.Logger, states: new(quota.Counter[account]),
	}}
}

// Schedule 先校验整批的到期上限，全部租户事务都提交后返回与请求同序的结果。
func (r *Registrar) Schedule(ctx context.Context, owner string, items []Spec) ([]Result, error) {
	limit := r.opts.Clock.Now().Add(MaxDelay)
	ops := make([]operation, len(items))
	for i := range items {
		if err := validateTimer(owner, items[i].Key, &items[i].Version, "version", i); err != nil {
			return nil, err
		}
		if items[i].FireAt.After(limit) {
			return nil, errorx.InvalidField(fmt.Sprintf("timers[%d].fire_time", i), "到期时间超过七天零一小时")
		}
		ops[i] = operation{tenant: items[i].TenantID, key: items[i].Key, spec: &items[i]}
	}
	return r.run(ctx, owner, ops)
}

// Cancel 取消请求中的定时器，保留最高版本。残留的近端索引只会触发一次额外扫描。
func (r *Registrar) Cancel(ctx context.Context, owner string, items []Ref) ([]Result, error) {
	ops := make([]operation, len(items))
	for i := range items {
		if err := validateTimer(owner, items[i].Key, items[i].MaxVersion, "max_version", i); err != nil {
			return nil, err
		}
		ops[i] = operation{tenant: items[i].TenantID, key: items[i].Key, ref: &items[i]}
	}
	return r.run(ctx, owner, ops)
}

type operation struct {
	tenant uuid.UUID
	key    Key
	spec   *Spec
	ref    *Ref
	result *Result
	claim  *IntentClaim
}

type tenantBatch struct {
	account
	ops    []operation
	keys   []Key
	near   []NearEntry
	claims []IntentClaim
}

func (r *Registrar) run(ctx context.Context, owner string, ops []operation) ([]Result, error) {
	results := make([]Result, len(ops))
	groups := make(map[uuid.UUID]*tenantBatch)
	for i, op := range ops {
		if op.tenant == uuid.Nil {
			return nil, errorx.InvalidField(fmt.Sprintf("timers[%d].tenant_id", i), "租户 ID 不能为空")
		}
		if groups[op.tenant] == nil {
			groups[op.tenant] = &tenantBatch{account: account{owner: owner, tenant: op.tenant}}
		}
		op.result = &results[i]
		b := groups[op.tenant]
		b.ops = append(b.ops, op)
		b.keys = append(b.keys, op.key)
		if op.claim != nil && op.claim.index == i {
			b.claims = append(b.claims, *op.claim)
		}
	}
	g, txctx := errgroup.WithContext(ctx)
	g.SetLimit(r.opts.Parallelism)
	for _, batch := range groups {
		if txctx.Err() != nil {
			break
		}
		g.Go(func() error {
			if err := txctx.Err(); err != nil {
				return err
			}
			return r.write(txctx, batch)
		})
	}
	err := g.Wait()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, registrationError(err)
	}
	var near []NearEntry
	for _, batch := range groups {
		near = append(near, batch.near...)
	}
	if len(near) > 0 {
		if err := r.opts.Index.Add(ctx, near); err != nil {
			r.opts.Metrics.IndexError("add")
		}
	}
	return results, nil
}

func registrationError(err error) error {
	if errors.Is(err, errInvalidIntent) {
		return err
	}
	return ErrUnavailable.WithCause(err)
}

func (r *Registrar) write(ctx context.Context, b *tenantBatch) error {
	slices.SortFunc(b.keys, func(a, b Key) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Name, b.Name))
	})
	b.keys = slices.Compact(b.keys)
	pending := r.quota.begin(b.account)
	for retries := 0; ; retries++ {
		err := r.opts.Tx.InTx(ctx, b.tenant, func(ctx context.Context) error {
			// 死锁与序列化失败时，事务管理器也可能自行从头再执行回调。
			r.quota.finish(ctx, pending, false)
			b.near = nil
			return r.fold(ctx, b, pending)
		})
		r.quota.finish(ctx, pending, err == nil)
		if err == nil {
			break
		}
		if retries >= 3 || !errors.Is(err, ErrConcurrentCreate) {
			return err
		}
	}
	counts := make(map[Outcome]int)
	for _, op := range b.ops {
		counts[op.result.Outcome]++
	}
	for outcome, n := range counts {
		r.opts.Metrics.Operation(b.owner, outcome, n)
	}
	return nil
}

// fold 只替换指针，保证补投递使用被覆盖前的版本。锁定后每个身份最终只写一行。
func (r *Registrar) fold(ctx context.Context, b *tenantBatch, p *reservation) error {
	book, err := r.claim(ctx, b)
	if err != nil {
		return err
	}
	locked, err := r.opts.Repo.Lock(ctx, b.tenant, b.owner, b.keys)
	if err != nil {
		return err
	}
	at, err := r.opts.Repo.DecisionTime(ctx, b.tenant)
	if err != nil {
		return err
	}
	if err := book.validate(b.ops, at); err != nil {
		return err
	}
	now := r.opts.Clock.Now().UTC().Truncate(time.Microsecond)
	original := make(map[Key]*Timer, len(locked))
	rows := make(map[Key]*Timer, len(b.keys))
	for _, t := range locked {
		original[t.Key] = t
		rows[t.Key] = t
	}
	var supplement []*Timer
	for _, op := range b.ops {
		old := rows[op.key]
		if book.replay(op, old) {
			continue
		}
		decision, err := r.decide(ctx, op, old, at, p)
		if err != nil {
			return err
		}
		*op.result = Result{Outcome: decision.Outcome, CurrentVersion: decision.Version}
		if decision.Supplement {
			supplement = append(supplement, old)
		}
		if decision.Write {
			rows[op.key] = r.apply(b.owner, op, old, decision.Version, now)
		}
		if op.spec != nil && (decision.Write || decision.Outcome == Unchanged) {
			op.result.FireID = rows[op.key].FireID
		}
		book.record(op)
	}
	if err := r.save(ctx, b, original, rows, supplement); err != nil {
		return err
	}
	return book.finish(ctx, r.opts.Repo, b.account, now, at)
}

func (r *Registrar) save(ctx context.Context, b *tenantBatch, original, rows map[Key]*Timer,
	supplement []*Timer,
) error {
	var inserts, updates []*Timer
	until := r.opts.Clock.Now().Add(NearWindow)
	for _, k := range b.keys {
		t := rows[k]
		if t == original[k] {
			continue
		}
		if original[k] == nil {
			inserts = append(inserts, t)
		} else {
			updates = append(updates, t)
		}
		if t.State == Pending && !t.DueAt().After(until) {
			b.near = append(b.near, NearEntry{ID: t.ID, TenantID: t.TenantID, Shard: t.Shard, DueAt: t.DueAt()})
		}
	}
	return r.persist(ctx, inserts, updates, supplement)
}

func (r *Registrar) decide(ctx context.Context, op operation, old *Timer, now time.Time,
	p *reservation,
) (Decision, error) {
	if op.ref != nil {
		return DecideCancel(old, *op.ref, now), nil
	}
	decideSpec := Decide
	if op.claim != nil {
		decideSpec = decideIntent
	}
	d := decideSpec(old, *op.spec, now)
	if !d.NeedsQuota {
		return d, nil
	}
	ok, err := p.Take(ctx, r.opts.Quota)
	if err != nil {
		return Decision{}, err
	}
	if !ok {
		d = Decision{Outcome: QuotaExceeded}
		if old != nil {
			d.Version = old.Version
		}
	}
	return d, nil
}

func (r *Registrar) apply(owner string, op operation, old *Timer, version int64, now time.Time) *Timer {
	var t Timer
	if old == nil {
		t = Timer{
			ID: r.opts.IDs.New(), Owner: owner, TenantID: op.tenant, Key: op.key,
			Shard: op.key.Shard(owner, op.tenant), State: Canceled,
		}
	} else {
		t = *old
	}
	t.Version, t.UpdatedAt = version, now
	if s := op.spec; s != nil {
		t.State, t.FireID, t.EndedAt = Pending, r.opts.IDs.New(), time.Time{}
		t.FireAt, t.ScheduledAt = s.FireAt.UTC().Truncate(time.Microsecond), now
		t.TraceParent, t.Payload = s.TraceParent, bytes.Clone(s.Payload)
	} else {
		// P3 等待只能用已确认发布的同一版本进行补偿，高代取消须抹掉旧代发布身份。
		if t.State == Pending || owner == "rule" || owner == "alarm" {
			t.State = Canceled
		}
		if owner == "rule" || owner == "alarm" {
			t.FireID, t.FireAt, t.ScheduledAt, t.TraceParent = uuid.Nil, time.Time{}, time.Time{}, ""
		}
		t.EndedAt, t.Payload = now, nil
	}
	return &t
}

func (r *Registrar) persist(ctx context.Context, inserts, updates, supplement []*Timer) error {
	if len(inserts) > 0 {
		inserted, err := r.opts.Repo.Insert(ctx, inserts)
		if err != nil {
			return err
		}
		if len(inserted) != len(inserts) {
			return ErrConcurrentCreate
		}
	}
	if len(updates) > 0 {
		if err := r.opts.Repo.Update(ctx, updates); err != nil {
			return err
		}
	}
	if len(supplement) > 0 {
		return r.opts.Repo.EnqueueFired(ctx, supplement)
	}
	return nil
}
