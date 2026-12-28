// Package audit 构造统一的业务审计记录 iot.event.v1.AuditRecord。
// 业务事务内经 outbox 写入（ADR-0028），无业务事务的操作可按 ADR-0043 同步发布。
//
// 用法（data 层的 Auditor 适配器，在 biz 的 Transactor.InTx 内被调用）：
//
//	w := outbox.NewWriter(outbox.WriterOptions{Service: "iam", Clock: clk})
//	rec, _ := audit.NewRecorder("iam", w, audit.WithClock(clk))
//	err := rec.Record(ctx, tx, audit.Entry{
//	    TenantID: tenantID, Entity: "user", Action: "updated",
//	    ResourceType: "iam.iot/User", ResourceName: "users/" + id,
//	    Old: oldUser, New: newUser, // API 表示（proto），按 (iot.common.v1.sensitivity) 脱敏
//	})
//
// 记录的 ID 与 occur_time 取自同一次时钟读数；操作者默认取自 context 中的主体（代租户时 actor_tenant_id 取 htid），
// 也可经 Entry.Actor 显式传入（SystemActor、匿名认证方法中被认证的用户）。方法名、权限码、请求 ID、追踪 ID
// 与可信的客户端 IP 自动取自 context。级联变更每个被改动的资源各记一条；幂等的无操作不记（由调用方保证）。
package audit

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
)

const (
	// CEType 是审计记录的 ce-type（全平台固定）。
	CEType = "iot.audit.record.created.v1"
	// PlatformTenantID 是平台租户的固定 ID（iam 设计 D3）：不针对任何租户的平台运维审计归入平台租户，
	// 平台人员的跨租户操作在平台租户另存副本。
	PlatformTenantID = "00000000-0000-7000-8000-000000000001"
)

// tokenPattern 是 subject 中 entity / action 段的格式（小写下划线，MQ-13）。
var tokenPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// reasonPattern 只接受 ERR-01 的原因码，拒绝把原始错误消息或凭据带入审计。
var reasonPattern = regexp.MustCompile(`^[A-Z][A-Z0-9_]{1,61}[A-Z0-9]$`)

// Actor 是审计记录的操作者。
type Actor struct {
	// Type 为主体类型。
	Type principal.Type
	// ID 为主体 ID：用户 ID、应用 ID、服务名（system:* 操作者为其名称）。
	ID string
	// DisplayName 为显示名。
	DisplayName string
	// TenantID 为操作者所属租户（代租户操作时为平台租户）；服务主体可为空。
	TenantID string
	// SessionID 为用户主体的会话 ID。
	SessionID string
}

// ActorFrom 从调用主体派生操作者：actor_tenant_id 取 htid（代租户时），否则取 tid。
func ActorFrom(p *principal.Principal) Actor {
	return Actor{
		Type: p.Type, ID: p.ID, DisplayName: p.Name, TenantID: p.ActorTenantID(), SessionID: p.SessionID,
	}
}

// SystemActor 返回 system:<name> 操作者（type = SERVICE、id = name），用于目录同步、引导、种子数据、
// 运维子命令等没有调用主体的变更（PG-15 的 created_by 为 system:<name>）。
func SystemActor(name string) Actor {
	return Actor{Type: principal.TypeService, ID: name, DisplayName: name}
}

// Entry 是一条待记录的审计。
type Entry struct {
	// TenantID 为被操作数据所属的租户（必填）；不针对任何租户的平台运维填 PlatformTenantID。
	TenantID string
	// Entity 为 subject 的实体段（小写下划线），如 user、access_key。
	Entity string
	// Action 为动作（小写过去式），如 created、updated、deleted、disabled；同时是 subject 末段。
	Action string
	// ResourceType 为资源类型，如 iam.iot/User（必填）。
	ResourceType string
	// ResourceName 为资源名，如 users/<id>；批量操作时为集合名。
	ResourceName string
	// Old 与 New 为变更前后的 API 表示（同一种 proto 消息），按 sensitivity 注解脱敏；创建时 Old 为 nil，删除时 New 为 nil。
	Old, New proto.Message
	// ChangedFields 为变化的字段路径（lower_snake_case）；为 nil 且前后值都存在时按顶层字段逐一比较生成。
	ChangedFields []string
	// Actor 显式指定操作者；为 nil 时从 context 主体派生，没有主体时报错。
	Actor *Actor
	// Method 覆盖 gRPC 方法全名；为空时取 context 中的服务端方法名。
	Method string
	// Permission 覆盖权限码；为空时取方法 (iot.common.v1.auth) 声明的权限码。
	Permission string
	// Result 是被审计操作的结果，零值按成功处理。
	Result eventv1.AuditRecord_Result
	// ErrorReason 为失败时必填的错误原因码（ERR-01），成功时必须为空。
	ErrorReason string
}

// EventWriter 在事务中写入待发布事件（outbox.Writer 实现）。
type EventWriter interface {
	Add(ctx context.Context, tx *gorm.DB, ev mq.Event) error
}

// Option 定制 Recorder。
type Option func(*Recorder)

// WithClock 注入时钟（occur_time 与记录 ID 的时间来源）。
func WithClock(c clock.Clock) Option { return func(r *Recorder) { r.clock = c } }

// Recorder 构造审计记录并写入 outbox。可并发使用。
type Recorder struct {
	service string
	writer  EventWriter
	clock   clock.Clock
}

// NewRecorder 创建记录器；service 为本服务名（记录的 source 与 subject 第 2 段）。
func NewRecorder(service string, w EventWriter, opts ...Option) (*Recorder, error) {
	if w == nil {
		return nil, errors.New("audit: 缺少事件写入器")
	}
	r, err := newRecorder(service, opts)
	if err != nil {
		return nil, err
	}
	r.writer = w
	return r, nil
}

func newRecorder(service string, opts []Option) (*Recorder, error) {
	if !tokenPattern.MatchString(service) {
		return nil, errors.New("audit: 服务名不合法")
	}
	r := &Recorder{service: service, clock: clock.Real()}
	for _, o := range opts {
		o(r)
	}
	return r, nil
}

// Record 构造审计记录并在 tx（业务事务）中写入 outbox，与业务数据一起提交或回滚。
func (r *Recorder) Record(ctx context.Context, tx *gorm.DB, e Entry) error {
	_, err := r.RecordID(ctx, tx, e)
	return err
}

// RecordID 写入审计并返回同一条 outbox 事件的 ID，供当前事务内需要留存审计引用的业务使用。
// 返回成功只代表写入当前事务，调用方仍须提交事务。
func (r *Recorder) RecordID(ctx context.Context, tx *gorm.DB, e Entry) (string, error) {
	ev, err := r.event(ctx, e)
	if err != nil {
		return "", err
	}
	if err := r.writer.Add(ctx, tx, ev); err != nil {
		return "", err
	}
	return ev.ID.String(), nil
}

func (r *Recorder) event(ctx context.Context, e Entry) (mq.Event, error) {
	rec, err := r.Build(ctx, e)
	if err != nil {
		return mq.Event{}, err
	}
	id, err := uuid.Parse(rec.GetId())
	if err != nil {
		return mq.Event{}, fmt.Errorf("audit: %w", err)
	}
	tenant, err := uuid.Parse(rec.GetTenantId())
	if err != nil {
		return mq.Event{}, fmt.Errorf("audit: %w", err)
	}
	return mq.Event{
		Subject: mq.AuditSubject(r.service, e.Entity, e.Action),
		Source:  mq.SourceOf(r.service),
		Type:    CEType,
		ID:      id,
		Tenant:  tenant,
		Time:    rec.GetOccurTime().AsTime(),
		Payload: rec,
	}, nil
}

// Build 构造审计记录（不写入）；Record 内部使用，也便于测试断言记录内容。
func (r *Recorder) Build(ctx context.Context, e Entry) (*eventv1.AuditRecord, error) {
	if err := e.validate(); err != nil {
		return nil, err
	}
	actor, err := resolveActor(ctx, e.Actor)
	if err != nil {
		return nil, err
	}
	occur := r.clock.Now().UTC().Truncate(time.Millisecond)
	rec := &eventv1.AuditRecord{
		Id:       idgen.NewV7At(occur).String(),
		Source:   r.service,
		TenantId: e.TenantID,
		Actor: &eventv1.Actor{
			Type: commonv1.PrincipalType(actor.Type), Id: actor.ID, DisplayName: actor.DisplayName,
		},
		ActorTenantId: actor.TenantID,
		SessionId:     actor.SessionID,
		Action:        e.Action,
		ResourceType:  e.ResourceType,
		ResourceName:  e.ResourceName,
		Result:        cmp.Or(e.Result, eventv1.AuditRecord_RESULT_SUCCEEDED),
		ErrorReason:   e.ErrorReason,
		RequestId:     grpcx.RequestID(ctx),
		OccurTime:     timestamppb.New(occur),
	}
	rec.Method, rec.Permission = methodAndPermission(ctx, e)
	if sc := trace.SpanContextFromContext(ctx); sc.HasTraceID() {
		rec.TraceId = sc.TraceID().String()
	}
	if ci := grpcx.ClientInfoFrom(ctx); ci.Trusted {
		rec.ClientIp = ci.IP
	}
	if err := fillValues(rec, e); err != nil {
		return nil, err
	}
	return rec, nil
}

func (e Entry) validate() error {
	if _, err := uuid.Parse(e.TenantID); err != nil {
		return fmt.Errorf("audit: tenant_id 非法: %w", err)
	}
	if !tokenPattern.MatchString(e.Entity) || !tokenPattern.MatchString(e.Action) {
		return fmt.Errorf("audit: entity %q 或 action %q 不符合小写下划线格式", e.Entity, e.Action)
	}
	if e.ResourceType == "" {
		return errors.New("audit: resource_type 不能为空")
	}
	if e.Old != nil && e.New != nil &&
		e.Old.ProtoReflect().Descriptor().FullName() != e.New.ProtoReflect().Descriptor().FullName() {
		return errors.New("audit: 变更前后的值必须是同一种消息")
	}
	switch e.Result {
	case eventv1.AuditRecord_RESULT_UNSPECIFIED, eventv1.AuditRecord_RESULT_SUCCEEDED:
		if e.ErrorReason != "" {
			return errors.New("audit: 成功记录不能包含 error_reason")
		}
	case eventv1.AuditRecord_RESULT_FAILED:
		if !reasonPattern.MatchString(e.ErrorReason) {
			return errors.New("audit: 失败记录必须包含合法的 error_reason")
		}
	default:
		return fmt.Errorf("audit: 未知的操作结果 %d", e.Result)
	}
	return nil
}

func resolveActor(ctx context.Context, explicit *Actor) (Actor, error) {
	if explicit != nil {
		if explicit.ID == "" || explicit.Type == principal.TypeUnspecified {
			return Actor{}, errors.New("audit: 显式操作者缺少类型或 ID")
		}
		return *explicit, nil
	}
	p, ok := principal.From(ctx)
	if !ok {
		return Actor{}, errors.New("audit: context 中没有调用主体，须显式指定操作者")
	}
	return ActorFrom(p), nil
}

func methodAndPermission(ctx context.Context, e Entry) (method, permission string) {
	method = e.Method
	if method == "" {
		method, _ = grpc.Method(ctx)
	}
	permission = e.Permission
	if permission == "" && method != "" {
		permission = grpcx.LookupAuthRule(method).GetPermission()
	}
	return method, permission
}
