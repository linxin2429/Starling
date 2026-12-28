package schema

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

// 补偿必须区分部署错误、永久冲突和基础设施暂时不可用。
var (
	ErrTableMissing    = errors.New("超级表不存在")
	ErrDatabaseMissing = errors.New("档位库不存在")
	ErrConflict        = errors.New("超级表结构冲突")
	ErrBudget          = errors.New("超过超级表预算")
	ErrTDUnavailable   = errors.New("时序库暂不可用")
)

// DDL 的触发来源，用于审计与指标。
const (
	Startup      = "startup"
	Published    = "tsl_published"
	Compensation = "write_compensation"
)

// FailureCode 返回补偿的终止原因；未知错误保留为 pending。
func FailureCode(err error) string {
	switch {
	case errors.Is(err, ErrProductNotFound):
		return "PRODUCT_NOT_FOUND"
	case errors.Is(err, ErrDatabaseMissing):
		return "DATABASE_MISSING"
	case errors.Is(err, ErrConflict), errors.Is(err, ErrInvalidSchema):
		return "SCHEMA_CONFLICT"
	case errors.Is(err, ErrBudget):
		return "ROW_BUDGET_EXCEEDED"
	default:
		return ""
	}
}

// Plan 是一次不可分割的结构登记与审计范围。Changes 为空时不执行 DDL，也不产生审计。
type Plan struct {
	Target
	Trigger string
	Version int64
	Columns []Column
	Created bool
	Changes []string
}

func (p *Plan) diff(cols, tags []Column, created bool) error {
	if !created && !p.compatible(cols, tags) {
		return ErrConflict
	}
	existing := make(map[string]Column, len(cols))
	for _, c := range cols {
		existing[c.Name] = c
	}
	p.Created = created
	for _, c := range p.Columns {
		op := "add_column"
		if old, ok := existing[c.Name]; ok {
			if old.Kind != c.Kind {
				return ErrConflict
			}
			if old.Width >= c.Width {
				continue
			}
			op = "modify_column"
		}
		change := op + " " + c.Name + " " + c.SQL()
		if c.FirstVersion > 0 {
			change += fmt.Sprintf(" v%d", c.FirstVersion)
		}
		p.Changes = append(p.Changes, change)
	}
	return nil
}

func (t Target) sameTags(have []Column) bool {
	want := t.Tags()
	if len(want) != len(have) {
		return false
	}
	for i, c := range want {
		if c != have[i] {
			return false
		}
	}
	return true
}

// Tables 只由 schema leader 使用，所有 DDL 均在提交开始审计后调用。
type Tables interface {
	Describe(ctx context.Context, t Target) (cols, tags []Column, err error)
	Ensure(ctx context.Context, p Plan) error
}

// Request 是 leader 领取时观察到的序号。Attempts 用于暂时性退避。
type Request struct {
	Target
	Sequence, Attempts int64
}

// Registry 保证结构登记与开始审计、处理结果与结束审计分别原子提交。
type Registry interface {
	Begin(ctx context.Context, p Plan) error
	Complete(ctx context.Context, p Plan, r *Request, operationErr error) error
	Due(ctx context.Context) ([]Request, time.Duration, error)
}

// Router 用同一档位时间表确定应维护的超级表。
type Router interface {
	Databases(ctx context.Context, id uuid.UUID) ([]route.Database, error)
}

// Manager 限于持有领导权期间使用。Guard 在产生外部副作用前重新验证租约。
type Manager struct {
	Clock   clock.Clock
	Devices []string
	Cache   *Cache
	Store   Registry
	Routes  Router
	Tables  Tables
	Guard   func(context.Context) error
	Observe func(trigger, result string)
	Age     func(time.Duration)
	mu      sync.Mutex
	active  map[Target]chan struct{}
}

// acquire 将同一张表的发布与写入补偿串行化。避免先后两次描述都看到旧宽度，
// 随后重复执行 DDL 或出现较旧的变更覆盖较新审计计划。不同超级表可以独立推进。
func (m *Manager) acquire(ctx context.Context, t Target) (func(), error) {
	for ctx.Err() == nil {
		m.mu.Lock()
		if m.active == nil {
			m.active = make(map[Target]chan struct{})
		}
		if done, ok := m.active[t]; ok {
			m.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-done:
				continue
			}
		}
		done := make(chan struct{})
		m.active[t] = done
		m.mu.Unlock()
		return func() {
			m.mu.Lock()
			defer m.mu.Unlock()
			delete(m.active, t)
			close(done)
		}, nil
	}
	return nil, ctx.Err()
}

// Initialize 补齐各个设备库和追踪、运维与汇总库的固定表。
func (m *Manager) Initialize(ctx context.Context) error {
	var failures []error
	for _, db := range m.Devices {
		for _, name := range []string{Extension, Events, Status, Commands} {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			t := Target{Database: db, Stable: name}
			failures = append(failures, m.apply(ctx, Plan{Target: t, Trigger: Startup}, nil))
		}
	}
	for _, t := range fixedTargets() {
		failures = append(failures, m.apply(ctx, Plan{Target: t, Trigger: Startup}, nil))
	}
	return errors.Join(failures...)
}

// Published 补齐该租户当前及仍有可读数据的所有档位库。
func (m *Manager) Published(ctx context.Context, key Key, storage *Storage) error {
	if storage == nil || storage.Version < 1 {
		return ErrInvalidSchema
	}
	if _, err := storage.start(); err != nil {
		return err
	}
	version := m.Cache.publish(key, storage).Version
	databases, err := m.Routes.Databases(ctx, key.TenantID)
	if err != nil {
		return fmt.Errorf("获取产品的租户档位: %w", err)
	}
	for _, db := range databases {
		for _, target := range []Target{ProductTable(db.Name, key), MirrorTable(db.Name, key)} {
			if err := m.apply(ctx, Plan{Target: target, Trigger: Published, Version: version}, nil); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *Manager) definition(ctx context.Context, p *Plan) error {
	if err := p.Validate(m.Devices); err != nil {
		return err
	}
	if p.Product == (Key{}) {
		p.Columns = Fixed(p.Stable)
		return nil
	}
	var s *Storage
	var err error
	if p.Trigger == Compensation {
		s, err = m.Cache.Refresh(ctx, p.Product)
	} else {
		s, err = m.Cache.Storage(ctx, p.Product, p.Version, true)
	}
	if err != nil {
		return err
	}
	p.Version = s.Version
	if p.IsMirror() {
		dir, err := m.Cache.directory(ctx, p.Product, s, true)
		if err != nil {
			return err
		}
		p.Columns, err = MirrorColumns(s.Columns, dir)
		return err
	}
	p.Columns = ProductColumns(s.Columns)
	return nil
}

func (m *Manager) prepare(ctx context.Context, p *Plan) error {
	if err := m.definition(ctx, p); err != nil || len(p.Columns) == 0 {
		return err
	}
	cols, tags, err := m.Tables.Describe(ctx, p.Target)
	if err != nil && !errors.Is(err, ErrTableMissing) {
		return fmt.Errorf("查看超级表结构: %w", err)
	}
	if err := p.diff(cols, tags, err != nil); err != nil {
		return err
	}
	if err := m.Guard(ctx); err != nil {
		return fmt.Errorf("登记前检查租约: %w", err)
	}
	if err := m.Store.Begin(ctx, *p); err != nil {
		return fmt.Errorf("登记目标结构: %w", err)
	}
	return nil
}

func (m *Manager) apply(ctx context.Context, p Plan, r *Request) (result error) {
	defer func() {
		if m.Observe == nil {
			return
		}
		code := FailureCode(result)
		if result == nil {
			code = "succeeded"
		} else if code == "" {
			code = "pending"
		}
		m.Observe(p.Trigger, code)
	}()
	release, err := m.acquire(ctx, p.Target)
	if err != nil {
		return err
	}
	defer release()
	err = m.prepare(ctx, &p)
	if err != nil {
		p.Changes = nil
	}
	if len(p.Changes) > 0 {
		if err = m.Guard(ctx); err == nil {
			err = m.Tables.Ensure(ctx, p)
		}
	}
	if len(p.Changes) == 0 && r == nil {
		return err
	}
	// 已送达的 DDL 即使超时也可能已执行。失去租约后只能补记结束审计，不能推进请求。
	if guardErr := m.Guard(ctx); guardErr != nil {
		r = nil
		err = errors.Join(err, guardErr)
	}
	finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if saveErr := m.Store.Complete(finish, p, r, err); saveErr != nil {
		return errors.Join(err, fmt.Errorf("保存结构变更结果: %w", saveErr))
	}
	return err
}

// Process 领取一批到期请求，暂时性失败只延迟当前超级表，不影响其他表。
func (m *Manager) Process(ctx context.Context) error {
	requests, age, err := m.Store.Due(ctx)
	if err != nil {
		return fmt.Errorf("领取补偿请求: %w", err)
	}
	if m.Age != nil {
		m.Age(age)
	}
	var failures []error
	for _, r := range requests {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		p := Plan{Target: r.Target, Trigger: Compensation}
		if err := m.apply(ctx, p, &r); err != nil {
			failures = append(failures, fmt.Errorf("%s/%s: %w", r.Database, r.Stable, err))
		}
	}
	return errors.Join(failures...)
}

// Run 在 leader 生命周期内按 200 ms 周期串行处理请求。
func (m *Manager) Run(ctx context.Context, report func(error)) {
	ticker := m.Clock.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C():
			if err := m.Process(ctx); err != nil && ctx.Err() == nil {
				report(err)
			}
		}
	}
}

func (p *Plan) compatible(cols, tags []Column) bool {
	if len(p.Columns) < 2 || len(cols) < 2 || cols[0].Name != "ts" || cols[0].Kind != "TIMESTAMP" || !p.sameTags(tags) {
		return false
	}
	key := p.Columns[1]
	return key.PrimaryKey == cols[1].PrimaryKey && (!key.PrimaryKey || key == cols[1])
}
