package biz_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

// 设备用例单测的公共夹具：真实用例 + mock 仓储与端口，数据范围、限流与指标用可断言的替身。

var (
	testNow     = time.Date(2026, 12, 12, 8, 0, 0, 0, time.UTC)
	testTenant  = uuid.MustParse("0193a1b2-7a4b-7c3d-8e5f-0123456789ab")
	testProduct = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000f1")
	deptA       = uuid.MustParse("0193a1b2-0000-7000-8000-00000000000a")
	deptB       = uuid.MustParse("0193a1b2-0000-7000-8000-00000000000b")
	deptChild   = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000a1")
	deptGone    = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000ee")
	errBoom     = errors.New("boom")
)

const (
	testUserID = "0193a1b2-0000-7000-8000-000000000101"
	testUser   = "user:" + testUserID
	otherUser  = "user:0193a1b2-0000-7000-8000-000000000102"
)

// directTx 直接执行 fn（事务语义由 data 集成测试验证），记录每次事务的类型。
type directTx struct {
	mu    *sync.Mutex
	calls *[]string
}

func (t directTx) record(kind string) {
	t.mu.Lock()
	*t.calls = append(*t.calls, kind)
	t.mu.Unlock()
}

func (t directTx) InTx(ctx context.Context, _ uuid.UUID, fn func(context.Context) error) error {
	t.record("tx")
	return fn(ctx)
}

func (t directTx) InReadOnly(ctx context.Context, _ uuid.UUID, fn func(context.Context) error) error {
	t.record("ro")
	return fn(ctx)
}

func (t directTx) InSnapshot(ctx context.Context, _ uuid.UUID, fn func(context.Context) error) error {
	t.record("snapshot")
	return fn(ctx)
}

// seqIDs 按顺序返回固定 ID。
type seqIDs struct{ n int }

func (s *seqIDs) New() uuid.UUID {
	s.n++
	return uuid.MustParse(fmt.Sprintf("0193a1b2-0000-7000-8000-%012d", s.n))
}

// fakeScope 模拟 ScopeResolver：部门 A 展开为 A 与其下级；deptGone 视为不存在（展开结果中被忽略）。
type fakeScope struct{ err error }

func (f fakeScope) Resolve(_ context.Context, sf authz.ScopeFilter) (authz.ScopeFilter, error) {
	if f.err != nil {
		return authz.ScopeFilter{}, f.err
	}
	if !sf.IncludeSubOrgs {
		return sf, nil
	}
	var out []string
	for _, o := range sf.OrgIDs {
		if o == deptGone.String() {
			continue
		}
		out = append(out, o)
		if o == deptA.String() {
			out = append(out, deptChild.String())
		}
	}
	sf.OrgIDs, sf.IncludeSubOrgs = out, false
	return sf, nil
}

// fakeLimiter 记录每次扣减的数量，err 非空时拒绝。
type fakeLimiter struct {
	err   error
	calls []int
}

func (l *fakeLimiter) AllowN(_ context.Context, _ uuid.UUID, n int) error {
	l.calls = append(l.calls, n)
	return l.err
}

// fakeQueryLimiter 记录获取与释放的次数。
type fakeQueryLimiter struct {
	err               error
	acquired, release int
	ops               []biz.QueryOp
}

func (l *fakeQueryLimiter) Acquire(_ context.Context, _ uuid.UUID, op biz.QueryOp) (func(), error) {
	l.ops = append(l.ops, op)
	if l.err != nil {
		return nil, l.err
	}
	l.acquired++
	return func() { l.release++ }, nil
}

// fakeMetrics 记录指标调用（key 为「方法:标签」）。
type fakeMetrics struct{ counts map[string]int }

func (m *fakeMetrics) add(k string, n int)                 { m.counts[k] += n }
func (m *fakeMetrics) DevicesCreated(source string, n int) { m.add("created:"+source, n) }
func (m *fakeMetrics) DevicesDeleted(cause string, n int)  { m.add("deleted:"+cause, n) }
func (m *fakeMetrics) SecretOperations(op string, n int)   { m.add("secret:"+op, n) }
func (m *fakeMetrics) FilterRejected(rule string)          { m.add("filter:"+rule, 1) }
func (m *fakeMetrics) QueryTimedOut(op string)             { m.add("timeout:"+op, 1) }

// deviceEnv 是设备用例的测试环境。
type deviceEnv struct {
	devices  *mock.MockDeviceRepo
	queries  *mock.MockDeviceQueryRepo
	refs     *mock.MockFilterRefRepo
	states   *mock.MockProductStateRepo
	usage    *mock.MockUsageRepo
	products *mock.MockProductCatalog
	secrets  *mock.MockDeviceSecrets
	events   *mock.MockEventPublisher
	auditor  *mock.MockAuditor
	batch    *fakeLimiter
	secret   *fakeLimiter
	query    *fakeQueryLimiter
	metrics  *fakeMetrics
	txCalls  []string
	deps     biz.DeviceDeps
	uc       *biz.DeviceUsecase
}

func newDeviceEnv(t *testing.T) *deviceEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &deviceEnv{
		devices: mock.NewMockDeviceRepo(ctrl), queries: mock.NewMockDeviceQueryRepo(ctrl),
		refs: mock.NewMockFilterRefRepo(ctrl), states: mock.NewMockProductStateRepo(ctrl),
		usage: mock.NewMockUsageRepo(ctrl), products: mock.NewMockProductCatalog(ctrl),
		secrets: mock.NewMockDeviceSecrets(ctrl), events: mock.NewMockEventPublisher(ctrl),
		auditor: mock.NewMockAuditor(ctrl), batch: &fakeLimiter{}, secret: &fakeLimiter{}, query: &fakeQueryLimiter{},
		metrics: &fakeMetrics{counts: map[string]int{}},
	}
	tx := directTx{mu: &sync.Mutex{}, calls: &e.txCalls}
	e.deps = biz.DeviceDeps{
		Journal: &scopeRecorder{},
		Tx:      tx, QueryTx: tx, Events: e.events, Auditor: e.auditor, Clock: clock.NewFake(testNow), IDs: &seqIDs{},
		Devices: e.devices, Queries: e.queries, FilterRefs: e.refs, ProductStates: e.states, Usage: e.usage,
		Products: e.products, Scope: fakeScope{}, Secrets: e.secrets, BatchLimiter: e.batch, SecretLimiter: e.secret,
		QueryLimiter: e.query, Metrics: e.metrics, Quota: biz.DeviceQuota{DevicesPerTenant: 100},
	}
	e.uc = biz.NewDeviceUsecase(e.deps)
	return e
}

// rebuild 以修改后的依赖重建用例。
func (e *deviceEnv) rebuild(mutate func(d *biz.DeviceDeps)) {
	mutate(&e.deps)
	e.uc = biz.NewDeviceUsecase(e.deps)
}

// as 返回主体 p 的 context。
func as(p *principal.Principal) context.Context {
	return principal.WithPrincipal(context.Background(), p)
}

// userCtx 返回租户内数据范围为 scope 的用户主体。
func userCtx(scope principal.DataScope, orgs ...uuid.UUID) context.Context {
	p := &principal.Principal{Type: principal.TypeUser, ID: testUserID, TenantID: testTenant.String(), DataScope: scope}
	for _, o := range orgs {
		p.OrgIDs = append(p.OrgIDs, o.String())
	}
	return as(p)
}

// adminCtx 返回数据范围为全部的用户主体。
func adminCtx() context.Context { return userCtx(principal.ScopeAll) }

// product 返回直连产品。
func product(nt biz.NodeType) biz.Product {
	return biz.Product{TenantID: testTenant, ID: testProduct, ProductKey: "a1B2c3D4e5F", NodeType: nt, Revision: 1}
}

// device 返回租户内的一台设备（部门 org、创建者 by）。
func device(id, org uuid.UUID, by string) *biz.Device {
	return &biz.Device{
		ID: id, TenantID: testTenant, ProductID: testProduct, ProductKey: "a1B2c3D4e5F", Name: "dev-" + id.String()[30:],
		DeviceSettings: biz.DeviceSettings{OrgID: org}, Enabled: true, CredentialRevision: 1, Revision: 3,
		CreatedAt: testNow, UpdatedAt: testNow, CreatedBy: by, UpdatedBy: by,
	}
}

// reasonOf 返回错误的 reason。
func reasonOf(err error) string { return errorx.ReasonOf(err) }

// fieldOf 返回 INVALID_ARGUMENT 的字段 metadata（field.<path> → 取值）。
func fieldOf(t *testing.T, err error) map[string]string {
	t.Helper()
	var e *errorx.Error
	require.ErrorAs(t, err, &e)
	out := map[string]string{}
	for k, v := range e.Metadata() {
		if len(k) > len("field.") && k[:len("field.")] == "field." {
			out[k[len("field."):]] = v
		}
	}
	return out
}

// payloads 返回事件载荷的类型名（按顺序）。
func payloads(evs []biz.Event) []string {
	out := make([]string, 0, len(evs))
	for _, ev := range evs {
		out = append(out, fmt.Sprintf("%T", ev.Payload))
	}
	return out
}

// captureEvents 记录发布的事件。
func (e *deviceEnv) captureEvents(out *[]biz.Event) *gomock.Call {
	return e.events.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, evs ...biz.Event) error {
			*out = append(*out, evs...)
			return nil
		})
}

// captureAudit 记录写入的审计。
func (e *deviceEnv) captureAudit(out *[]biz.AuditEntry) *gomock.Call {
	return e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, entries ...biz.AuditEntry) error {
			*out = append(*out, entries...)
			return nil
		})
}

// actions 返回审计动作（按顺序）。
func actions(entries []biz.AuditEntry) []string {
	out := make([]string, 0, len(entries))
	for i := range entries {
		out = append(out, entries[i].Entity+"."+entries[i].Action)
	}
	return out
}
