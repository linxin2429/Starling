// Package export 定义可恢复导出。查询范围和授权快照在创建时固定，文件与签发信息互相隔离。
package export

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// 固定的任务类型和资源集合。
const (
	Kind       = "export"
	Collection = "dataExportTasks"
	Create     = "data:dataExportTask:create"
	Read       = "data:dataExportTask:read"
	Cancel     = "data:dataExportTask:cancel"
	Sign       = "data:dataExportTask:generateDownloadUrl"
)

// 服务端支持的文件与查询类型。
const (
	CSV           = "csv"
	XLSX          = "xlsx"
	Raw           = "raw"
	Aggregate     = "aggregate"
	State         = "state"
	Interpolation = "interpolation"
	Rollup        = "rollup"
	Event         = "event"
	Status        = "status"
)

// Selection 与 API 的 oneof 一一对应，便于保存实际授权的参数。格式版本变更时保留旧读取器。
type Selection struct {
	Format, Source string
	ProductID      uuid.UUID
	Devices        []uuid.UUID
	query.Range
	Paths                       []string
	Functions                   []query.Function
	IntervalNanos               int64
	TimeZone                    string
	Fill                        query.Fill
	Path                        string
	Connectivity                bool
	Running                     []string
	StartEvent, StopEvent       string
	GapNanos                    int64
	StepNanos                   int64
	Mode                        analytics.Mode
	Granularity, EventID, Level string
}

func (s Selection) permissions(required ...string) []string {
	code := grant.Property
	switch s.Source {
	case Event:
		code = grant.Events
	case Status:
		code = grant.Status
	case State:
		required = append(required, grant.State)
		switch {
		case s.Connectivity:
			code = grant.Status
		case s.StartEvent != "":
			code = grant.Events
		}
	}
	required = append(required, code)
	slices.Sort(required)
	return required
}

// Spec 是独立于任务元数据的业务记录，不允许在任务查询中返回。
type Spec struct {
	Selection
	Grant grant.Snapshot
	// Directory 绑定属性目录和完整窗口的写入代次、覆盖修订、模型及路由修订。
	Directory [32]byte
}

// Result 只包含已完成对象的可公开统计。
type Result struct {
	Rows, Size                  int64
	ReadStart, ReadEnd, Expires time.Time
}

// Task 只含安全元数据。失败信息使用白名单原因，屏蔽对象路径、查询内容与第三方错误。
type Task struct {
	ID                      uuid.UUID
	State, Creator, Format  string
	Progress                int
	CancelRequested         bool
	Created, Started, Ended time.Time
	Result                  *Result
	Reason                  string
	Dimension, Limit        string
	Code                    int32
}

// Download 仅在签发成功后返回调用方，不写入审计或幂等表。
type Download struct {
	URL     string
	Expires time.Time
}

// Repository 的变更必须与授权、配额、审计和任务表在同一事务中提交。
type Repository interface {
	CreateExport(context.Context, grant.Request, Spec) (Task, error)
	GetExport(context.Context, grant.Snapshot, uuid.UUID) (Task, error)
	ListExports(context.Context, grant.Snapshot, listing.Query) ([]Task, int64, error)
	CancelExport(context.Context, grant.Snapshot, grant.Request, uuid.UUID) (Task, error)
	LoadSpec(context.Context, uuid.UUID, uuid.UUID) (Spec, error)
	RecordIssue(context.Context, grant.Request, Task) error
}

// Service 复核调用者、创建者和设备全集，所有非公开数据均留在服务端。
type Service struct {
	Clock       clock.Clock
	Repo        Repository
	Access      grant.Service
	Source      Source
	Files       Objects
	Enabled     func(uuid.UUID) bool
	DownloadTTL time.Duration
	Observe     func(context.Context, string, int64)
}

// Admitted 在每次执行或提交前检查当前租户；历史读取和取消不要求已准入。
func (s *Service) Admitted(tenant uuid.UUID) bool {
	return tenant != uuid.Nil && s.Enabled != nil && s.Enabled(tenant)
}

// Authorize 供任务元数据和取消操作使用，始终从主库获得完整当前范围。
func (s *Service) Authorize(ctx context.Context, code string) (grant.Snapshot, error) {
	g, err := grant.Caller(ctx, []string{code}, false)
	if err != nil {
		return grant.Snapshot{}, err
	}
	return s.Access.Check(ctx, "export", g)
}

func live(g grant.Snapshot) bool { return g.CanDispatch != nil && g.CanDispatch() }

// Start 先复核全部输入，再在单个短事务内固定任务和授权条件。
func (s *Service) Start(ctx context.Context, q Selection, id uuid.UUID) (Task, error) {
	if err := q.validate(s.Clock.Now()); err != nil {
		return Task{}, err
	}
	g, err := grant.Caller(ctx, q.permissions(Create), true)
	if err != nil {
		return Task{}, err
	}
	if !s.Admitted(g.TenantID) {
		return Task{}, biz.ErrPermissionDenied
	}
	q.Devices = slices.Clone(q.Devices)
	slices.SortFunc(q.Devices, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
	g, err = s.Access.Devices(ctx, "export", g, q.ProductID, q.Devices)
	if err != nil {
		return Task{}, err
	}
	// 存储不通只拒绝创建新导出。普通读写与共享清理器保持可用。
	if s.Files == nil {
		return Task{}, biz.ErrUnavailable
	}
	if err := s.Files.Ready(ctx, g.TenantID); err != nil {
		return Task{}, biz.ErrUnavailable.WithCause(err)
	}
	digest, err := s.Source.Validate(ctx, g.Actor(), q)
	if err != nil {
		return Task{}, err
	}
	r, err := grant.NewRequest(g, "create_export", id, q)
	if err != nil {
		return Task{}, err
	}
	if !live(g) {
		return Task{}, biz.ErrUnavailable
	}
	g.Version = 1
	return s.Repo.CreateExport(ctx, r, Spec{Selection: q, Directory: digest, Grant: g})
}

// Stop 与后台步骤争用同一任务行，成功提交后才执行清理钩子。
func (s *Service) Stop(ctx context.Context, task, id uuid.UUID) (Task, error) {
	g, err := s.Authorize(ctx, Cancel)
	if err != nil {
		return Task{}, err
	}
	r, err := grant.NewRequest(g, "cancel_export", id, task)
	if err != nil {
		return Task{}, err
	}
	return s.Repo.CancelExport(ctx, g, r, task)
}

// Confirm 按原始权限及业务版本复核创建者。存储内容不一致时禁止降低所需权限。
func (s *Service) Confirm(ctx context.Context, spec Spec, file File, creator, op string) (grant.Snapshot, error) {
	g := spec.Grant
	if g.TenantID != file.Tenant || g.Version != 1 || spec.Format != file.Format || g.Creator() != creator ||
		!slices.Equal(g.Permissions, spec.permissions(Create)) {
		return grant.Snapshot{}, biz.ErrPermissionDenied
	}
	return s.Access.Devices(ctx, op, g, spec.ProductID, spec.Devices)
}

func unavailable(rule string) error { return biz.ErrExportFileUnavailable.WithMetadata("rule", rule) }

// 只有已确认缺失或长度不符才判定成品不可用，连接失败允许客户端稍后重试。
func downloadFailure(err error) error {
	if errors.Is(err, ErrCheckpoint) || errors.Is(err, biz.ErrExportFileUnavailable) {
		return unavailable("unavailable")
	}
	return biz.ErrUnavailable.WithCause(err)
}

// Issue 除任务可见性外，逐次复核两个主体当前的源权限。不允许签发暂存对象。
func (s *Service) Issue(ctx context.Context, task, id uuid.UUID) (Download, error) {
	g, err := grant.Caller(ctx, []string{Sign, Read}, false)
	if err != nil {
		return Download{}, err
	}
	g, err = s.Access.Check(ctx, "sign", g)
	if err != nil {
		return Download{}, err
	}
	if !s.Admitted(g.TenantID) {
		return Download{}, biz.ErrPermissionDenied
	}
	t, err := s.Repo.GetExport(ctx, g, task)
	if err != nil {
		return Download{}, err
	}
	if t.State != "succeeded" || t.Result == nil {
		return Download{}, unavailable("not_ready")
	}
	if !t.Result.Expires.After(s.Clock.Now()) {
		return Download{}, unavailable("expired")
	}
	spec, err := s.Repo.LoadSpec(ctx, g.TenantID, task)
	if err != nil {
		return Download{}, err
	}
	f := File{Tenant: g.TenantID, Task: t.ID, Format: t.Format}
	if err := s.Files.Head(ctx, f, t.Result.Size); err != nil {
		return Download{}, downloadFailure(err)
	}
	return s.issue(ctx, g, id, t, spec, f)
}

func (s *Service) issue(ctx context.Context, g grant.Snapshot, id uuid.UUID, t Task, spec Spec,
	f File,
) (Download, error) {
	owner, err := s.Confirm(ctx, spec, f, t.Creator, "sign")
	if err != nil {
		return Download{}, err
	}
	g.Permissions = spec.permissions(Read, Sign)
	signer, err := s.Access.Devices(ctx, "sign", g, spec.ProductID, spec.Devices)
	if err != nil {
		return Download{}, err
	}
	if !signer.All() && signer.Creator() != t.Creator {
		return Download{}, biz.ErrExportTaskNotFound
	}
	r, err := grant.NewRequest(signer, "sign_export", id, t.ID)
	if err != nil {
		return Download{}, err
	}
	if !live(owner) || !live(signer) {
		return Download{}, biz.ErrUnavailable
	}
	if err := s.Repo.RecordIssue(ctx, r, t); err != nil {
		return Download{}, err
	}
	return s.sign(ctx, f, t.Result.Expires, owner, signer)
}

func (s *Service) sign(ctx context.Context, f File, expires time.Time, owner, signer grant.Snapshot) (Download,
	error,
) {
	ttl := min(5*time.Minute, s.DownloadTTL, expires.Sub(s.Clock.Now())).Truncate(time.Second)
	if ttl < time.Second {
		return Download{}, unavailable("expired")
	}
	if !live(owner) || !live(signer) || !s.Admitted(f.Tenant) {
		return Download{}, biz.ErrUnavailable
	}
	url, err := s.Files.Sign(ctx, f, ttl)
	if err != nil {
		return Download{}, downloadFailure(err)
	}
	if !live(owner) || !live(signer) || !s.Admitted(f.Tenant) {
		return Download{}, biz.ErrUnavailable
	}
	if url.Expires.After(expires) || !url.Expires.After(s.Clock.Now()) || url.URL == "" {
		return Download{}, unavailable("unavailable")
	}
	return url, nil
}
