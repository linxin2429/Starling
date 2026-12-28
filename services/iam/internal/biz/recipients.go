package biz

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// RecipientKind 是收件人选择器的种类。
type RecipientKind string

const (
	// RecipientUser 指定本租户用户。
	RecipientUser RecipientKind = "user"
	// RecipientRole 按角色选择本租户用户。
	RecipientRole RecipientKind = "role"
	// RecipientDepartment 按部门选择用户，可选择包含下级。
	RecipientDepartment RecipientKind = "department"
	// MaxRecipients 是收件人去重后的硬上限，先核上限再对重试名单取交集。
	MaxRecipients = 500
)

// RecipientFields 限定单次请求所需的最少数据。
type RecipientFields int32

const (
	// RecipientNone 只返回用户 ID 与修订。
	RecipientNone RecipientFields = 1
	// RecipientEmail 只解封邮箱。
	RecipientEmail RecipientFields = 2
	// RecipientPhone 只解封手机。
	RecipientPhone RecipientFields = 3
)

// RecipientSelector 选中一个用户、角色或部门。
type RecipientSelector struct {
	Kind               RecipientKind
	ID                 uuid.UUID
	IncludeDescendants bool
}

// RecipientQuery 的 OnlyUsers 只能缩小原选择器范围，不能扩大。
type RecipientQuery struct {
	TenantID   uuid.UUID
	BusinessID uuid.UUID
	Selectors  []RecipientSelector
	Fields     RecipientFields
	OnlyUsers  []uuid.UUID
}

// RecipientMatch 是快照中已去重的用户，记录全部命中的零基选择器下标。
type RecipientMatch struct {
	UserID   uuid.UUID
	Revision int64
	Indexes  []int32
}

// NotificationRecipient 仅在当前调用返回所需联系方式，禁止缓存、记日志或写入事件。
type NotificationRecipient struct {
	RecipientMatch
	Available    bool
	Email, Phone string
}

// RecipientResolution 表示一次解析的结果，禁用租户不返回任何用户。
type RecipientResolution struct {
	Enabled     bool
	TenantEpoch int64
	Recipients  []NotificationRecipient
}

// RecipientReader 在调用方的同一个只读快照中完成名单确定和所需密文的最小投影。
type RecipientReader interface {
	MatchRecipients(ctx context.Context, tid uuid.UUID, selectors []RecipientSelector) ([]RecipientMatch, error)
	RecipientContacts(ctx context.Context, tid uuid.UUID, ids []uuid.UUID,
		fields RecipientFields) (map[uuid.UUID]SealedPII, error)
}

// RecipientAudit 是解析的唯一审计视图，不带选择器 ID、账号、地址或密文。
type RecipientAudit struct {
	BusinessID                                               uuid.UUID
	UserSelectors, RoleSelectors, DepartmentSelectors, Count int
	Result                                                   string
}

// RecipientResolver 为 notify 内侧派发进程解析启用的同租户收件人。
type RecipientResolver struct {
	tx      Transactor
	tenants TenantReader
	reader  RecipientReader
	sealer  PIISealer
	auditor Auditor
}

// NewRecipientResolver 创建收件人解析用例。
func NewRecipientResolver(tx Transactor, tenants TenantReader, reader RecipientReader, sealer PIISealer,
	auditor Auditor,
) *RecipientResolver {
	return &RecipientResolver{tx: tx, tenants: tenants, reader: reader, sealer: sealer, auditor: auditor}
}

func (q *RecipientQuery) validate() (*RecipientAudit, error) {
	if q.TenantID == uuid.Nil || len(q.Selectors) < 1 || len(q.Selectors) > 64 || len(q.OnlyUsers) > MaxRecipients ||
		q.Fields < RecipientNone || q.Fields > RecipientPhone {
		return nil, InvalidField("selectors", "收件人解析请求无效")
	}
	summary := &RecipientAudit{BusinessID: q.BusinessID}
	for _, s := range q.Selectors {
		if err := summary.add(s); err != nil {
			return nil, err
		}
	}
	if slices.Contains(q.OnlyUsers, uuid.Nil) || len(sortedUnique(q.OnlyUsers)) != len(q.OnlyUsers) {
		return nil, InvalidField("only_user_ids", "重试用户名单无效")
	}
	return summary, nil
}

func (a *RecipientAudit) add(s RecipientSelector) error {
	if s.ID == uuid.Nil || s.Kind != RecipientDepartment && s.IncludeDescendants {
		return InvalidField("selectors", "仅有效部门可以包含下级")
	}
	switch s.Kind {
	case RecipientUser:
		a.UserSelectors++
	case RecipientRole:
		a.RoleSelectors++
	case RecipientDepartment:
		a.DepartmentSelectors++
	default:
		return InvalidField("selectors", "选择器种类无效")
	}
	return nil
}

// Resolve 在主库确定完整的有界名单，只在快照外按需解封。审计未成功写入则不交付任何数据。
func (r *RecipientResolver) Resolve(ctx context.Context, q RecipientQuery) (*RecipientResolution, error) {
	if internalCaller(ctx, q.TenantID) != "notify" {
		return nil, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用方无权解析收件人")
	}
	summary, err := q.validate()
	if err != nil {
		return nil, err
	}
	var (
		out    *RecipientResolution
		sealed map[uuid.UUID]SealedPII
	)
	err = r.tx.InSnapshot(ctx, q.TenantID, func(ctx context.Context) error {
		t, err := r.tenants.GetTenant(ctx, q.TenantID)
		if err != nil {
			return err
		}
		if t == nil || t.ID != q.TenantID || t.TenantEpoch <= 0 {
			return errorx.Unavailable(errorx.ReasonUnavailable, "租户状态不可用")
		}
		out = &RecipientResolution{Enabled: t.Active(), TenantEpoch: t.TenantEpoch}
		if !out.Enabled {
			return nil
		}
		sealed, err = r.read(ctx, &q, out)
		return err
	})
	if out == nil {
		return nil, err
	}
	if err == nil && out.Enabled && q.Fields != RecipientNone {
		err = r.unseal(ctx, &q, out.Recipients, sealed)
	}
	if auditErr := r.audit(ctx, q.TenantID, summary, out, err); auditErr != nil {
		return nil, errors.Join(auditErr, err)
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (r *RecipientResolver) read(ctx context.Context, q *RecipientQuery, out *RecipientResolution) (
	map[uuid.UUID]SealedPII, error,
) {
	matches, err := r.reader.MatchRecipients(ctx, q.TenantID, q.Selectors)
	if err != nil {
		return nil, err
	}
	if len(matches) > MaxRecipients {
		return nil, errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "单次解析不能超过 500 名收件人")
	}
	only := make(map[uuid.UUID]bool, len(q.OnlyUsers))
	for _, id := range q.OnlyUsers {
		only[id] = true
	}
	var ids []uuid.UUID
	for i := range matches {
		m := &matches[i]
		if len(only) > 0 && !only[m.UserID] {
			continue
		}
		ids = append(ids, m.UserID)
		out.Recipients = append(out.Recipients, NotificationRecipient{
			RecipientMatch: *m, Available: q.Fields == RecipientNone,
		})
	}
	if len(ids) == 0 || q.Fields == RecipientNone {
		return nil, nil
	}
	return r.reader.RecipientContacts(ctx, q.TenantID, ids, q.Fields)
}

func (r *RecipientResolver) unseal(ctx context.Context, q *RecipientQuery, recipients []NotificationRecipient,
	sealed map[uuid.UUID]SealedPII,
) error {
	for i := range recipients {
		rec := &recipients[i]
		c, ok := sealed[rec.UserID]
		if !ok {
			return errorx.Unavailable(errorx.ReasonUnavailable, "收件人快照不完整")
		}
		if c.Empty() {
			continue
		}
		pii, err := r.sealer.Open(ctx, q.TenantID, rec.UserID, c)
		if err != nil {
			return fmt.Errorf("解封收件人联系方式: %w", err)
		}
		if q.Fields == RecipientEmail {
			rec.Email, rec.Available = pii.Email, pii.Email != ""
		} else {
			rec.Phone, rec.Available = pii.Phone, pii.Phone != ""
		}
	}
	return nil
}

func (r *RecipientResolver) audit(ctx context.Context, tid uuid.UUID, summary *RecipientAudit,
	out *RecipientResolution, err error,
) error {
	switch {
	case err != nil:
		summary.Result = errorx.ReasonOf(err)
	case !out.Enabled:
		summary.Result = "tenant_disabled"
	default:
		summary.Result = "resolved"
		summary.Count = len(out.Recipients)
	}
	return r.tx.InTx(ctx, tid, func(ctx context.Context) error {
		return r.auditor.Record(ctx, AuditEntry{
			TenantID: tid, Entity: "notification_recipient", Action: "resolved",
			ResourceType: "iam.iot/Tenant", ResourceName: "tenants/" + tid.String(), New: summary,
		})
	})
}
