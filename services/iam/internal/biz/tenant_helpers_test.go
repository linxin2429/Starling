package biz_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
	"github.com/linxin2429/Starling/services/iam/internal/data/catalog"
)

// 内嵌目录不可变，可跨用例并发读取。各用例仍独立创建依赖和检查加载错误。
var loadEmbeddedCatalog = sync.OnceValues(catalog.Load)

// 租户用例测试的公共环境（标识符带 tenant 前缀，避免与其他子领域的测试冲突）。

var (
	tenantNow     = time.Date(2026, 11, 29, 8, 0, 0, 0, time.UTC)
	errTenantBoom = errors.New("boom")
	tenantActorID = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000e1")
)

// tenantStrongPassword 满足普通租户默认口令策略。
const tenantStrongPassword = "Str0ng-Secret!x"

// tenantSeqID 返回 seqIDs 第 n 次生成的 ID（seqIDs 从 n = 0x40 开始，第一次为 0x41）。
func tenantSeqID(n byte) uuid.UUID { return uuid.UUID{15: n, 6: 0x70, 8: 0x80} }

// tenantSealCall 记录一次 Seal 调用；txCount 为调用时已开始的事务数（fakeTx 在 InTx 开头登记），
// 为 0 即调用发生在建租户事务之外。
type tenantSealCall struct {
	tenantID, userID uuid.UUID
	pii              biz.UserPII
	txCount          int
}

// tenantSealer 记录 Seal 调用（userSealed 生成密文），可注入错误。
type tenantSealer struct {
	tx    *fakeTx
	calls []tenantSealCall
	err   error
}

func (s *tenantSealer) Seal(_ context.Context, tenantID, userID uuid.UUID, pii biz.UserPII) (biz.SealedPII, error) {
	s.calls = append(s.calls, tenantSealCall{tenantID: tenantID, userID: userID, pii: pii, txCount: len(s.tx.tenants)})
	if s.err != nil {
		return biz.SealedPII{}, s.err
	}
	return userSealed(pii), nil
}

func (s *tenantSealer) Open(context.Context, uuid.UUID, uuid.UUID, biz.SealedPII) (biz.UserPII, error) {
	return biz.UserPII{}, errors.New("建租户不应解密 PII")
}

// tenantHasher 包装 fakeHasher，记录每次 Hash 调用时已开始的事务数（含义同 tenantSealCall.txCount）。
type tenantHasher struct {
	*fakeHasher
	tx     *fakeTx
	hashTx []int
}

func (h *tenantHasher) Hash(ctx context.Context, pw string) (string, error) {
	h.hashTx = append(h.hashTx, len(h.tx.tenants))
	return h.fakeHasher.Hash(ctx, pw)
}

// tenantSteps 记录事务内各步骤的调用顺序；事件与审计写入同样计入。
type tenantSteps struct {
	steps   []string
	events  []biz.Event
	audits  []biz.AuditEntry
	epochs  []biz.AuditEntry
	pubErr  error
	auditEr error
}

func (s *tenantSteps) add(name string) { s.steps = append(s.steps, name) }

// Publish 实现 biz.EventPublisher。
func (s *tenantSteps) Publish(_ context.Context, events ...biz.Event) error {
	s.add("Publish")
	if s.pubErr != nil {
		return s.pubErr
	}
	s.events = append(s.events, events...)
	return nil
}

// Record 实现 biz.Auditor。
func (s *tenantSteps) Record(_ context.Context, entries ...biz.AuditEntry) error {
	if len(entries) == 1 && entries[0].Entity == "grant_epoch" {
		s.epochs = append(s.epochs, entries[0])
		return s.auditEr
	}
	s.add("Record")
	if s.auditEr != nil {
		return s.auditEr
	}
	s.audits = append(s.audits, entries...)
	return nil
}

// tenantEnv 是租户用例的测试环境：仓储为 mock，事务、事件与审计为记录型替身。
type tenantEnv struct {
	t       *testing.T
	reader  *mock.MockTenantReader
	repo    *mock.MockTenantRepo
	builtin *mock.MockBuiltinRoleRepo
	roles   *mock.MockRoleRepo
	users   *mock.MockUserRepo
	sealer  *tenantSealer
	hasher  *tenantHasher
	rec     *tenantSteps
	tx      *fakeTx
	cat     *biz.Catalog
	bounds  biz.PolicyBounds
	uc      *biz.TenantUsecase

	// 以下为 expectProvision 捕获的写入。
	inserted *biz.Tenant
	policy   biz.SecurityPolicy
	created  []*biz.User
	bindings map[uuid.UUID][]uuid.UUID
}

func newTenantEnv(t *testing.T) *tenantEnv {
	t.Helper()
	return newTenantEnvBounds(t, biz.DefaultPolicyBounds())
}

// newTenantEnvBounds 与 newTenantEnv 相同，但使用指定的安全策略边界。
func newTenantEnvBounds(t *testing.T, bounds biz.PolicyBounds) *tenantEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	cat, err := loadEmbeddedCatalog()
	require.NoError(t, err)
	e := &tenantEnv{
		t: t, reader: mock.NewMockTenantReader(ctrl), repo: mock.NewMockTenantRepo(ctrl),
		builtin: mock.NewMockBuiltinRoleRepo(ctrl), roles: mock.NewMockRoleRepo(ctrl), users: mock.NewMockUserRepo(ctrl),
		rec: &tenantSteps{}, tx: &fakeTx{}, cat: cat, bounds: bounds,
	}
	e.sealer = &tenantSealer{tx: e.tx}
	e.hasher = &tenantHasher{fakeHasher: &fakeHasher{}, tx: e.tx}
	ids := &seqIDs{n: 0x40}
	versionRepo := mock.NewMockVersionRepo(ctrl)
	versionRepo.EXPECT().AdvanceEpochs(gomock.Any(), gomock.Any(), biz.EpochGrant, gomock.Any()).
		DoAndReturn(epochAdvanced).AnyTimes()
	versionRepo.EXPECT().BumpPermVersion(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, tid uuid.UUID) (*biz.TenantSetting, error) {
			return &biz.TenantSetting{TenantID: tid, PermVersion: 2, OrgTreeVersion: 1}, nil
		}).AnyTimes()
	e.uc = biz.NewTenantUsecase(biz.TenantDeps{
		Versions: biz.NewVersions(versionRepo, nil, nil, e.rec, nil),
		Tx:       e.tx, Tenants: e.reader, Repo: e.repo, Catalog: cat,
		Features:  biz.NewFeatureGate(cat, e.reader),
		Templates: biz.NewCatalogSyncer(e.tx, cat, e.reader, e.builtin, nil, e.rec, ids, nil),
		Roles:     e.roles, Users: e.users, Passwords: biz.NewPasswords(e.hasher, weakSet{"password123!": true}),
		Sealer: e.sealer, Bounds: e.bounds, Events: e.rec, Auditor: e.rec, Clock: clock.NewFake(tenantNow), IDs: ids,
	})
	return e
}

// tenantCtx 返回携带主体 p 的 context。
func tenantCtx(t *testing.T, p *principal.Principal) context.Context {
	return principal.WithPrincipal(t.Context(), p)
}

// tenantOperator 返回平台租户内的平台运营用户。
func tenantOperator(t *testing.T) context.Context {
	return tenantCtx(t, &principal.Principal{
		Type: principal.TypeUser, ID: tenantActorID.String(), TenantID: biz.PlatformTenantID.String(),
		Roles: []string{"platform_operator"},
	})
}

// tenantRow 返回普通租户（标准版，revision 3）。
func tenantRow() *biz.Tenant {
	return &biz.Tenant{
		ID: tenantA, Code: "acme", DisplayName: "Acme", State: biz.TenantActive, PlanCode: "standard",
		StorageTier: biz.StorageTierD90, FeatureOverrides: map[string]bool{}, Revision: 3,
		CreatedAt: tenantNow.Add(-time.Hour), UpdatedAt: tenantNow.Add(-time.Hour),
	}
}

// tenantPlatformRow 返回平台租户。
func tenantPlatformRow() *biz.Tenant {
	return &biz.Tenant{
		ID: biz.PlatformTenantID, Code: biz.PlatformTenantCode, DisplayName: "平台租户", State: biz.TenantActive,
		PlanCode: "platform", StorageTier: biz.StorageTierD30, FeatureOverrides: map[string]bool{}, IsPlatform: true,
		Revision: 1, CreatedAt: tenantNow, UpdatedAt: tenantNow,
	}
}

// tenantWith 返回租户的修改副本。
func tenantWith(t *biz.Tenant, mutate func(*biz.Tenant)) *biz.Tenant {
	c := t.Clone()
	mutate(c)
	return c
}

// expectProvision 登记一次建租户事务内的全部仓储调用（租户 id、是否平台租户、用户绑定的模板 templates），
// 并捕获写入的数据。fail 非空时该步骤返回 errTenantBoom，其后的步骤不再登记（"MissingRole" 表示模板角色读取为空）。
func (e *tenantEnv) expectProvision(id uuid.UUID, platform bool, fail string, templates ...string) {
	ret := func(step string) error {
		e.rec.add(step)
		if step == fail {
			return errTenantBoom
		}
		return nil
	}
	e.repo.EXPECT().InsertTenant(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, t *biz.Tenant) error {
		e.inserted = t
		return ret("InsertTenant")
	})
	if fail == "InsertTenant" {
		return
	}
	e.repo.EXPECT().InsertTenantSetting(gomock.Any(), id, gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _, _ uuid.UUID, p *biz.SecurityPolicy) error {
			e.policy = *p
			return ret("InsertTenantSetting")
		})
	if fail == "InsertTenantSetting" {
		return
	}
	e.builtin.EXPECT().ListBuiltinRoles(gomock.Any(), id).DoAndReturn(func(context.Context, uuid.UUID,
	) ([]biz.BuiltinRole, error) {
		return nil, ret("ApplyTemplates")
	})
	if fail == "ApplyTemplates" {
		return
	}
	n := len(e.cat.TemplatesFor(platform))
	e.builtin.EXPECT().InsertBuiltinRole(gomock.Any(), id, gomock.Any()).Return(nil).Times(n)
	e.builtin.EXPECT().ReplaceRolePermissions(gomock.Any(), id, gomock.Any(), gomock.Any()).Return(nil).Times(n)
	e.builtin.EXPECT().SetCatalogVersion(gomock.Any(), id, e.cat.Version()).Return(nil)
	var roles []*biz.Role
	if fail != "MissingRole" {
		for _, code := range templates {
			roles = append(roles, &biz.Role{ID: tenantRoleID(code), TenantID: id, Code: code, TemplateCode: code})
		}
	}
	e.roles.EXPECT().GetRolesByCodes(gomock.Any(), id, gomock.Any()).
		DoAndReturn(func(context.Context, uuid.UUID, []string) ([]*biz.Role, error) {
			if err := ret("GetRolesByCodes"); err != nil {
				return nil, err
			}
			return roles, nil
		})
	if fail == "GetRolesByCodes" || fail == "MissingRole" {
		return
	}
	e.users.EXPECT().InsertUsers(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, u []*biz.User) error {
		e.created = u
		return ret("InsertUsers")
	})
	if fail == "InsertUsers" {
		return
	}
	e.roles.EXPECT().InsertSubjectBindings(gomock.Any(), id, biz.SubjectUser, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ uuid.UUID, _ biz.SubjectType, b map[uuid.UUID][]uuid.UUID) error {
			e.bindings = b
			return ret("InsertSubjectBindings")
		})
}

// tenantRoleID 返回模板角色在测试中的固定 ID。
func tenantRoleID(code string) uuid.UUID { return uuid.NewSHA1(uuid.NameSpaceOID, []byte(code)) }

// auditActions 返回记录的审计（entity.action）。
func (e *tenantEnv) auditActions() []string {
	out := make([]string, 0, len(e.rec.audits))
	for i := range e.rec.audits {
		out = append(out, e.rec.audits[i].Entity+"."+e.rec.audits[i].Action)
	}
	return out
}

// eventNames 返回发布的事件（entity.action）。
func (e *tenantEnv) eventNames() []string {
	out := make([]string, 0, len(e.rec.events))
	for _, ev := range e.rec.events {
		entity, action := ev.Payload.EventName()
		out = append(out, entity+"."+action)
	}
	return out
}
