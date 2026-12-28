package biz

import (
	"context"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 可导出的两类业务事实，共享查询授权和对象范围。
const (
	Records = "RECORDS"
	Stats   = "STATISTICS"
)

// ExportSpec 锁定创建时查询、时点、权限和行数上限。
type ExportSpec struct {
	Kind    string
	Query   Query
	Grant   Grant
	MaxRows int
}

// File 是已完成的导出材料元数据，不含签名 URL。
type File struct {
	Key               string
	RowCount          int32
	Size              int64
	SHA256            []byte
	Expires, Snapshot time.Time
}

// Task 与通用长任务的进度和结果边界对齐。
type Task struct {
	ID, TenantID, Creator, State, Reason string
	Spec                                 ExportSpec
	Progress                             int32
	CancelRequested                      bool
	CreatedAt, StartedAt, EndedAt        time.Time
	Result                               *File
}

// Link 是仅可返回一次的签名地址。
type Link struct {
	URL     string
	Expires time.Time
}

// Exports 将事务内的状态更新、提交后提示和事务外的签名严格分离。
type Exports interface {
	CreateTask(ctx context.Context, t Task) (Task, func(context.Context), error)
	Task(ctx context.Context, id string) (Task, error)
	Tasks(ctx context.Context, q listing.Query, owner string) (Page[Task], error)
	CancelTask(ctx context.Context, id, actor string) (Task, func(context.Context), error)
	Sign(ctx context.Context, t Task, d time.Duration, verify func(context.Context) error) (Link, error)
}

func exportPermissions(kind string, q Query) []string {
	required := []string{readAlarm, "alarm:alarm:export"}
	if kind == Stats {
		required = append(required, "alarm:alarm:statistics")
	}
	if q.Platform {
		required = append(required, "alarm:security:read")
	}
	slices.Sort(required)
	return required
}

// CreateTask 此阶段仅写任务和步骤 outbox。材料生成由后台执行。
func (e *Engine) CreateTask(ctx context.Context, c Command, s ExportSpec) (Task, error) {
	if _, err := User(ctx); err != nil {
		return Task{}, err
	}
	required := exportPermissions(s.Kind, s.Query)
	scope, err := e.current(ctx, required...)
	if err != nil {
		return Task{}, err
	}
	if scope.DataScope != principal.ScopeAll {
		return Task{}, ErrDenied
	}
	if v, ok, err := e.replay[Task](ctx, c); ok || err != nil {
		return v, err
	}
	if !e.Config.Export || !e.enabled(c.TenantID) {
		return Task{}, ErrState
	}
	if err := e.normalize(&s.Query, s.Kind); err != nil {
		return Task{}, err
	}
	at := e.now()
	s.Grant, s.MaxRows = scope.Grant, e.Config.MaxRows
	s.Grant.ID = newID(at)
	t := Task{ID: newID(at), TenantID: c.TenantID, Spec: s, Creator: c.Actor, CreatedAt: at}
	var after func(context.Context)
	task, err := e.write(ctx, c, func(ctx context.Context, a *Audit) (Task, error) {
		if !scope.valid(e.now()) {
			return Task{}, ErrDenied
		}
		if err := e.Store.AdjustUsage(ctx, "exports", 1, e.Config.ActiveExports); err != nil {
			return Task{}, err
		}
		key := "exports-" + at.Format(time.DateOnly)
		if err := e.Store.AdjustUsage(ctx, key, 1, e.Config.DailyExports); err != nil {
			return Task{}, err
		}
		result, commit, err := e.Exports.CreateTask(ctx, t)
		if err != nil {
			return Task{}, err
		}
		a.ID, a.State, after = t.ID, result.State, commit
		return result, nil
	})
	if err == nil && after != nil {
		after(ctx)
	}
	return task, err
}

func (e *Engine) exportOwner(ctx context.Context, c Command) (string, error) {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeUser || p.HomeTenantID != "" || p.TenantID != c.TenantID {
		return "", ErrDenied
	}
	scope, err := e.current(ctx, c.Permission)
	if err != nil {
		return "", err
	}
	if scope.DataScope == principal.ScopeAll {
		return "", nil
	}
	return Actor(ctx), nil
}

// Task 只有本人或全范围主体可查看任务进度。
func (e *Engine) Task(ctx context.Context, c Command) (Task, error) {
	owner, err := e.exportOwner(ctx, c)
	if err != nil {
		return Task{}, err
	}
	return e.read(ctx, c.TenantID, func(ctx context.Context) (Task, error) {
		t, err := e.Exports.Task(ctx, c.ID)
		if err != nil {
			return Task{}, err
		}
		if owner != "" && owner != t.Creator {
			return Task{}, ErrTaskNotFound
		}
		return t, nil
	})
}

// Tasks 可见性谓词必须先于汇总和分页。
func (e *Engine) Tasks(ctx context.Context, c Command, q listing.Query) (Page[Task], error) {
	owner, err := e.exportOwner(ctx, c)
	if err != nil {
		return Page[Task]{}, err
	}
	return e.read(ctx, c.TenantID, func(ctx context.Context) (Page[Task], error) {
		return e.Exports.Tasks(ctx, q, owner)
	})
}

// CancelTask 在事务提交后通知框架，释放配额和处理未完成分片。
func (e *Engine) CancelTask(ctx context.Context, c Command) (Task, error) {
	if _, err := e.Task(ctx, c); err != nil {
		return Task{}, err
	}
	var after func(context.Context)
	task, err := e.write(ctx, c, func(ctx context.Context, a *Audit) (Task, error) {
		t, hook, err := e.Exports.CancelTask(ctx, c.ID, c.Actor)
		after, a.State, a.alreadyCanceled = hook, t.State, hook == nil
		return t, err
	})
	if err == nil && after != nil {
		after(ctx)
	}
	return task, err
}

// CheckExport 每一步以原始三代授权复核，不使用任务创建者的旧用户令牌。
func (e *Engine) CheckExport(ctx context.Context, tenant string, s ExportSpec) error {
	if !e.enabled(tenant) || !slices.Equal(s.Grant.Permissions, exportPermissions(s.Kind, s.Query)) {
		return ErrDenied
	}
	_, err := e.authorize(ctx, tenant, s.Grant)
	return err
}

type exportGrants struct{ creator, reader Scope }

// 下载需要原创建授权和当前下载授权分别成立。校验文件可能跨越租约，签名前按原始代次续验。
func (e *Engine) downloadAccess(ctx context.Context, c Command, t Task) (exportGrants, error) {
	if !e.enabled(c.TenantID) || !slices.Equal(t.Spec.Grant.Permissions, exportPermissions(t.Spec.Kind, t.Spec.Query)) {
		return exportGrants{}, ErrDenied
	}
	creator, err := e.authorize(ctx, c.TenantID, t.Spec.Grant)
	if err != nil {
		return exportGrants{}, err
	}
	reader, err := e.current(ctx, append(slices.Clone(t.Spec.Grant.Permissions), c.Permission)...)
	if err != nil {
		return exportGrants{}, err
	}
	if reader.DataScope != principal.ScopeAll || !creator.valid(e.now()) {
		return exportGrants{}, ErrDenied
	}
	return exportGrants{creator: creator, reader: reader}, nil
}

// Download 同时检查创建授权和当前使用者全部数据权限，签名链接不写入可回放响应。
func (e *Engine) Download(ctx context.Context, c Command) (Link, error) {
	t, err := e.Task(ctx, c)
	if err != nil {
		return Link{}, err
	}
	if t.State != "succeeded" || t.Result == nil || !t.Result.Expires.After(e.now()) {
		return Link{}, ErrFile
	}
	grants, err := e.downloadAccess(ctx, c, t)
	if err != nil {
		return Link{}, err
	}
	verify := func(ctx context.Context) error {
		at := e.now()
		if !grants.creator.refreshDue(at) && !grants.reader.refreshDue(at) {
			return nil
		}
		fresh, err := e.downloadAccess(ctx, c, t)
		if err != nil {
			return err
		}
		grants = fresh
		return nil
	}
	link, err := e.Exports.Sign(ctx, t, min(15*time.Minute, t.Result.Expires.Sub(e.now())), verify)
	if err != nil {
		return Link{}, err
	}
	c.Sensitive = true
	return e.write(ctx, c, func(_ context.Context, a *Audit) (Link, error) {
		if !grants.creator.valid(e.now()) || !grants.reader.valid(e.now()) || !link.Expires.After(e.now()) {
			return Link{}, ErrDenied
		}
		a.State, a.Count = t.State, int64(t.Result.RowCount)
		return link, nil
	})
}
