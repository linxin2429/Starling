package lro

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// 以下是单元测试用的内存实现：任务表、outbox 与事务（回滚时恢复快照）。真实 SQL 由集成测试验证。

var (
	tenantA = uuid.MustParse("0190f3c2-0000-7000-8000-0000000000a1")
	tenantB = uuid.MustParse("0190f3c2-0000-7000-8000-0000000000b2")
	t0      = time.Date(2026, 12, 12, 8, 0, 0, 0, time.UTC)
)

// memDB 保存任务与已写入 outbox 的事件。
type memDB struct {
	mu     sync.Mutex
	tasks  map[uuid.UUID]*Task
	events []mq.Event
	// 故障注入：对应操作返回该错误（nil 表示正常）。
	loadErr, updateErr, insertErr, listErr, deleteErr, addErr error
}

func newMemDB() *memDB { return &memDB{tasks: map[uuid.UUID]*Task{}} }

// snapshot 返回当前状态的深拷贝。
func (m *memDB) snapshot() (map[uuid.UUID]*Task, []mq.Event) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tasks := make(map[uuid.UUID]*Task, len(m.tasks))
	for id, t := range m.tasks {
		tasks[id] = cloneTask(t)
	}
	return tasks, slices.Clone(m.events)
}

func (m *memDB) restore(tasks map[uuid.UUID]*Task, events []mq.Event) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tasks, m.events = tasks, events
}

// task 返回任务的拷贝。
func (m *memDB) task(id uuid.UUID) *Task {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t, ok := m.tasks[id]; ok {
		return cloneTask(t)
	}
	return nil
}

// put 直接写入任务（准备数据）。
func (m *memDB) put(t *Task) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tasks[t.ID] = cloneTask(t)
}

// popEvent 取出最早的一条事件（模拟 relay 发布、执行者消费）。
func (m *memDB) popEvent(t *testing.T) mq.Event {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	require.NotEmpty(t, m.events, "没有待投递的步骤消息")
	ev := m.events[0]
	m.events = m.events[1:]
	return ev
}

func (m *memDB) eventCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.events)
}

func cloneTask(t *Task) *Task {
	c := *t
	c.Params, c.Checkpoint, c.Result = slices.Clone(t.Params), slices.Clone(t.Checkpoint), slices.Clone(t.Result)
	if t.Error != nil {
		c.Error = proto.Clone(t.Error).(*statuspb.Status)
	}
	if t.StartTime != nil {
		v := *t.StartTime
		c.StartTime = &v
	}
	if t.EndTime != nil {
		v := *t.EndTime
		c.EndTime = &v
	}
	c.ended = nil
	return &c
}

// memRepo 实现 repo。
type memRepo struct{ db *memDB }

func (r memRepo) insert(_ context.Context, _ *gorm.DB, t *Task, _ time.Time) error {
	r.db.mu.Lock()
	defer r.db.mu.Unlock()
	if r.db.insertErr != nil {
		return r.db.insertErr
	}
	r.db.tasks[t.ID] = cloneTask(t)
	return nil
}

func (r memRepo) load(_ context.Context, _ *gorm.DB, tenantID, id uuid.UUID, _ bool) (*Task, error) {
	r.db.mu.Lock()
	defer r.db.mu.Unlock()
	if r.db.loadErr != nil {
		return nil, r.db.loadErr
	}
	t, ok := r.db.tasks[id]
	if !ok || t.TenantID != tenantID {
		return nil, ErrNotFound
	}
	return cloneTask(t), nil
}

func (r memRepo) update(_ context.Context, _ *gorm.DB, t *Task, _ time.Time, _ string) error {
	r.db.mu.Lock()
	defer r.db.mu.Unlock()
	if r.db.updateErr != nil {
		return r.db.updateErr
	}
	if _, ok := r.db.tasks[t.ID]; !ok {
		return ErrNotFound
	}
	r.db.tasks[t.ID] = cloneTask(t)
	return nil
}

func (r memRepo) list(match func(*Task) bool, limit int) ([]taskRef, error) {
	r.db.mu.Lock()
	defer r.db.mu.Unlock()
	if r.db.listErr != nil {
		return nil, r.db.listErr
	}
	var out []taskRef
	for _, t := range r.db.tasks {
		if match(t) {
			out = append(out, taskRef{tenantID: t.TenantID, id: t.ID})
		}
	}
	slices.SortFunc(out, func(a, b taskRef) int { return slices.Compare(a.id[:], b.id[:]) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (r memRepo) listExpired(_ context.Context, _ *gorm.DB, before time.Time, limit int) ([]taskRef, error) {
	return r.list(func(t *Task) bool { return t.State.Terminal() && t.EndTime.Before(before) }, limit)
}

func (r memRepo) listStuck(_ context.Context, _ *gorm.DB, before time.Time, limit int) ([]taskRef, error) {
	return r.list(func(t *Task) bool { return !t.State.Terminal() && t.ProgressTime.Before(before) }, limit)
}

func (r memRepo) deleteExpired(_ context.Context, _ *gorm.DB, tenantID uuid.UUID, ids []uuid.UUID,
	before time.Time,
) ([]ExpiredTask, error) {
	r.db.mu.Lock()
	defer r.db.mu.Unlock()
	if r.db.deleteErr != nil {
		return nil, r.db.deleteErr
	}
	var tasks []ExpiredTask
	for _, id := range ids {
		t, ok := r.db.tasks[id]
		if ok && t.TenantID == tenantID && t.State.Terminal() && t.EndTime.Before(before) {
			delete(r.db.tasks, id)
			tasks = append(tasks, ExpiredTask{ID: t.ID, Kind: t.Kind})
		}
	}
	return tasks, nil
}

// memEvents 实现 eventWriter，写入 memDB（随事务回滚）。
type memEvents struct{ db *memDB }

func (w memEvents) AddAt(_ context.Context, _ *gorm.DB, ev mq.Event, _ time.Time) error {
	w.db.mu.Lock()
	defer w.db.mu.Unlock()
	if w.db.addErr != nil {
		return w.db.addErr
	}
	w.db.events = append(w.db.events, ev)
	return nil
}

// errCommit 模拟提交失败。
var errCommit = errors.New("提交失败")

// memTx 实现 Transactor 与 PlatformLister：fn 出错或注入提交失败时恢复快照（回滚）。
type memTx struct {
	db *memDB
	mu sync.Mutex
	// commits 为已尝试的提交次数；failAt 中的序号（从 1 起）提交失败。
	commits int
	failAt  map[int]bool
	// tenants 记录每次租户事务的租户；platform 记录平台只读事务次数。
	tenants  []uuid.UUID
	platform int
}

func (x *memTx) InTx(ctx context.Context, tenantID uuid.UUID, fn func(context.Context, *gorm.DB) error) error {
	x.mu.Lock()
	x.tenants = append(x.tenants, tenantID)
	x.mu.Unlock()
	return x.run(ctx, fn)
}

func (x *memTx) InReadOnly(ctx context.Context, fn func(context.Context, *gorm.DB) error) error {
	x.mu.Lock()
	x.platform++
	x.mu.Unlock()
	return x.run(ctx, fn)
}

func (x *memTx) run(ctx context.Context, fn func(context.Context, *gorm.DB) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tasks, events := x.db.snapshot()
	defer func() {
		if p := recover(); p != nil { // 与 pkg/db 相同：回滚后重新 panic
			x.db.restore(tasks, events)
			panic(p)
		}
	}()
	if err := fn(ctx, nil); err != nil {
		x.db.restore(tasks, events)
		return err
	}
	x.mu.Lock()
	x.commits++
	fail := x.failAt[x.commits]
	x.mu.Unlock()
	if fail {
		x.db.restore(tasks, events)
		return errCommit
	}
	return nil
}

// failNextCommit 让第 n 次之后的下一次提交失败：after 为从现在起先成功的提交次数。
func (x *memTx) failNextCommit(after int) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.failAt == nil {
		x.failAt = map[int]bool{}
	}
	x.failAt[x.commits+after+1] = true
}

// hookCall 是一次钩子调用。
type hookCall struct {
	id    uuid.UUID
	to    State
	after bool
}

// hooks 记录两个钩子的调用；onErr / afterErr 为注入的错误。
type hooks struct {
	mu       sync.Mutex
	calls    []hookCall
	onErr    error
	afterErr error
}

func (h *hooks) onTerminal(_ context.Context, _ *gorm.DB, t *Task, to State) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.onErr != nil {
		return h.onErr
	}
	h.calls = append(h.calls, hookCall{id: t.ID, to: to})
	return nil
}

func (h *hooks) afterTerminal(_ context.Context, t *Task, to State) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.calls = append(h.calls, hookCall{id: t.ID, to: to, after: true})
	return h.afterErr
}

func (h *hooks) list() []hookCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.calls)
}

// env 是单元测试环境。
type env struct {
	db      *memDB
	tx      *memTx
	hooks   *hooks
	clock   *clock.Fake
	store   *Store
	metrics *Metrics
	reg     *prometheus.Registry
}

func newEnv(t *testing.T) *env {
	t.Helper()
	e := &env{db: newMemDB(), hooks: &hooks{}, clock: clock.NewFake(t0), reg: prometheus.NewRegistry()}
	e.tx = &memTx{db: e.db}
	e.metrics = NewMetrics(e.reg)
	s, err := newStore("device_task", memEvents{db: e.db}, memRepo{db: e.db}, StoreOptions{
		Service: "device", OnTerminal: e.hooks.onTerminal, AfterTerminal: e.hooks.afterTerminal,
		Clock: e.clock, IDs: idgen.V7{}, Metrics: e.metrics, Logger: quiet(),
	})
	require.NoError(t, err)
	e.store = s
	return e
}

// create 在一个事务中创建任务。
func (e *env) create(t *testing.T, tenant uuid.UUID, kind string) *Task {
	t.Helper()
	task := &Task{TenantID: tenant, Kind: kind, CreatedBy: "user:u1", Params: json.RawMessage(`{"n":1}`)}
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context, tx *gorm.DB) error {
		return e.store.Create(ctx, tx, task)
	}))
	return task
}

// message 把 outbox 事件转换为执行者收到的消息。
func message(t *testing.T, ev mq.Event) *mq.Message {
	t.Helper()
	b, err := proto.Marshal(ev.Payload)
	require.NoError(t, err)
	m := &mq.Message{Subject: ev.Subject, Data: b, Header: map[string][]string{}}
	m.Header.Set(mq.HeaderType, ev.Type)
	if ev.Tenant != uuid.Nil {
		m.Header.Set(mq.HeaderTenant, ev.Tenant.String())
	}
	return m
}

// stepMessage 构造一条步骤消息。
func stepMessage(t *testing.T, tenant, id uuid.UUID, kind string, step int64) *mq.Message {
	t.Helper()
	return message(t, mq.Event{
		Subject: mq.TaskSubject("device", kind), Type: StepEventType("device", kind), Tenant: tenant,
		Payload: &eventv1.TaskStep{TenantId: tenant.String(), TaskId: id.String(), Kind: kind, Step: step},
	})
}
