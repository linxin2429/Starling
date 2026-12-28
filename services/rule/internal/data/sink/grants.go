package sink

import (
	"context"
	"errors"
	"strings"
	"time"
	"uuid"

	"gorm.io/gorm"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/iamclient"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// Epochs 固定试连发起者的三代授权；权限被短暂撤销后旧试连不再有效。
type Epochs struct{ TenantEpoch, PrincipalEpoch, GrantEpoch int64 }

// Grants 强校验试连发起人对租户目标的操作资格，返回一次本地租约校验方法。
type Grants interface {
	Check(context.Context, biz.Actor, Epochs) (Epochs, func() bool, error)
}

// IAM 复用规则服务的广播失效和主库强读。
type IAM struct{ Leases *iamclient.GrantLeases }

// Check 使用 IAM 的单租户强复核，要求权限和数据范围同时匹配。
func (g IAM) Check(ctx context.Context, a biz.Actor, expected Epochs) (Epochs, func() bool, error) {
	const purpose = iamv1.GrantPurpose_GRANT_PURPOSE_PERMISSIONS
	item := &iamv1.GrantCheck{
		CheckId: 1, PrincipalType: commonv1.PrincipalType_PRINCIPAL_TYPE_USER,
		AuthorizerId: a.User, Purpose: purpose, RequiredPermissions: []string{"rule:sink:testConnection"},
	}
	if expected != (Epochs{}) {
		item.ExpectedEpochs = &iamv1.GrantEpochs{
			TenantEpoch:    expected.TenantEpoch,
			PrincipalEpoch: expected.PrincipalEpoch, GrantEpoch: expected.GrantEpoch,
		}
	}
	r, l, err := g.Leases.Check(ctx, &iamv1.BatchCheckGrantsRequest{
		TenantId: a.Tenant, RequestId: uuid.NewV4().String(), Checks: []*iamv1.GrantCheck{item},
	})
	if err != nil {
		return Epochs{}, nil, biz.ErrUnavailable.WithCause(err)
	}
	if !r.GetEnabled() || r.GetTenantId() != a.Tenant || len(r.GetResults()) != 1 {
		return Epochs{}, nil, biz.ErrDenied
	}
	result := r.GetResults()[0]
	if result.GetCheckId() != 1 || result.GetPurpose() != purpose || !result.GetAllowed() ||
		result.GetScope() != iamv1.DataScope_DATA_SCOPE_ALL || !l.CanDispatch() {
		return Epochs{}, nil, biz.ErrDenied
	}
	ep := Epochs{
		TenantEpoch: r.GetTenantEpoch(), PrincipalEpoch: result.GetPrincipalEpoch(),
		GrantEpoch: r.GetGrantEpoch(),
	}
	if expected != (Epochs{}) && ep != expected {
		return Epochs{}, nil, biz.ErrDenied
	}
	return ep, l.CanDispatch, nil
}

type approval struct {
	Epochs
	ID, CreatedBy     string
	CredentialVersion int64
	UpdatedAt         time.Time
	Valid             func() bool `gorm:"-"`
}

func (s *Store) approval(ctx context.Context, a biz.Actor, c biz.Change) (approval, error) {
	var p approval
	switch c.Operation {
	case biz.Test:
		p.CreatedBy = actor(a)
	case biz.Publish, biz.Activate:
		err := s.tx(ctx, a.Tenant, func(_ context.Context, tx *gorm.DB) error {
			return s.passed(tx, a, c, &p)
		})
		if err != nil {
			return approval{}, err
		}
	default:
		return p, nil
	}
	a.User = strings.TrimPrefix(p.CreatedBy, "user:")
	ep, valid, err := s.Grants.Check(ctx, a, p.Epochs)
	if err != nil {
		return approval{}, err
	}
	p.Epochs, p.Valid = ep, valid
	return p, nil
}

func (s *Store) passed(tx *gorm.DB, a biz.Actor, c biz.Change, p *approval) error {
	r := s.Registry[a.Tenant]
	q := tx.Table("rule_sink_test AS t").Select(`t.id,t.created_by,t.updated_at,t.credential_version,
        t.tenant_epoch,t.principal_epoch,t.grant_epoch`).
		Joins(`JOIN rule_sink_credential c ON c.tenant_id=t.tenant_id AND c.target_id=t.target_id
            AND c.target_revision=t.target_revision AND c.credential_version=t.credential_version`).
		Where("t.tenant_id=? AND t.target_id=? AND t.target_revision=?", a.Tenant, c.TargetID, c.Revision).
		Where("t.group_name=? AND t.route_revision=? AND t.policy_revision=?", r.Group, r.Revision, r.PolicyRevision).
		Where("t.state='PASSED' AND t.authorized_at IS NOT NULL AND c.state IN ('STAGED','ACTIVE')").
		Where("t.updated_at>=?", s.now().Add(-10*time.Minute))
	if c.CredentialVersion != 0 {
		q = q.Where("t.credential_version=?", c.CredentialVersion)
	}
	err := found(q.Order("t.updated_at DESC,t.id DESC").Limit(1).Scan(p))
	if errors.Is(err, biz.ErrNotFound) {
		return biz.ErrTest
	}
	return err
}

func (s *Store) verify(tx *gorm.DB, a biz.Actor, c biz.Change, p approval, f *biz.Facts) error {
	if p.Valid == nil {
		return nil
	}
	if !p.Valid() {
		return biz.ErrUnavailable
	}
	if c.Operation == biz.Test {
		return nil
	}
	var latest approval
	if err := s.passed(tx, a, c, &latest); err != nil {
		return err
	}
	if latest.ID != p.ID || latest.Epochs != p.Epochs || latest.CreatedBy != p.CreatedBy ||
		latest.CredentialVersion != p.CredentialVersion || !latest.UpdatedAt.Equal(p.UpdatedAt) {
		return biz.ErrConflict
	}
	f.PassedAt = p.UpdatedAt
	return nil
}
