//go:build integration

package server

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/services/iam/conf"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/testutil"
)

// errTenantHoldRollback 让持锁事务回滚（释放占位行）。
var errTenantHoldRollback = errors.New("持锁事务回滚")

// TestTenantConcurrency 覆盖设计第 5.3、17 节中租户与安全策略写路径的并发用例：租户写事务只锁 tenant 行、安全策略
// 写事务只锁 tenant_setting 行，交错执行时结果与串行一致，版本单调、事件版本不重复、etag 只随策略变化；每个用例结束时
// 断言业务连接池没有发生 40P01 / 40001 重试。
func TestTenantConcurrency(t *testing.T) {
	// 业务连接池须容纳同时等锁的全部请求（默认测试配置为 8）。
	e := startServerWith(t, func(c *conf.Config) { c.DB.MaxConns = 16 })
	x := newTenantITEnv(t, e)
	cases := []struct {
		name string
		run  func(t *testing.T, x *tenantITEnv)
	}{
		{"并发创建同编码租户恰好一个成功", tenantRaceCreate},
		{"交替并发停用与启用版本连续", tenantRaceDisableEnable},
		{"UpdateTenant 与 DisableTenant 并发", tenantRaceUpdateDisable},
		{"并发更新安全策略带相同 etag 恰好一个成功", tenantRacePolicyEtag},
		{"更新安全策略与创建部门并发", tenantRacePolicyVsDepartment},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			before := t2TxMetrics(t, e)
			c.run(t, x)
			after := t2TxMetrics(t, e)
			require.Greater(t, after.txs, before.txs, "事务指标应随本用例的请求增加")
			assert.Zero(t, after.retries-before.retries, "只锁 tenant 行时不应发生死锁或序列化失败重试")
		})
	}
}

// tenantRace 让 calls 在同一时刻竞争：测试事务先执行 holdSQL 取得锁（行锁或唯一索引上的未提交行），等所有请求都在
// 数据库上等锁后再结束（commit 为 false 时回滚），使各请求的事务同时继续执行。返回各请求的错误（与 calls 同序）。
// 持锁事务在平台租户的上下文中执行（tenant 为平台级表，不受 RLS 约束）。
func tenantRace(t *testing.T, x *tenantITEnv, holdSQL string, holdArgs []any, commit bool,
	calls ...func() error,
) []error {
	t.Helper()
	return tenantRaceIn(t, x, biz.PlatformTenantID, holdSQL, holdArgs, commit, calls...)
}

// tenantRaceIn 与 tenantRace 相同，但持锁事务在租户 tenant 的上下文中执行（锁 tenant_setting 等受 RLS 约束的行）。
func tenantRaceIn(t *testing.T, x *tenantITEnv, tenant uuid.UUID, holdSQL string, holdArgs []any, commit bool,
	calls ...func() error,
) []error {
	t.Helper()
	locked, held := make(chan struct{}), make(chan error, 1)
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce) // 断言提前失败时也结束持锁事务，连接池才能关闭
	go func() {
		ctx := db.WithTenant(context.Background(), tenant.String())
		held <- x.e.db.App.InTx(ctx, func(ctx context.Context) error {
			if err := x.e.db.App.Conn(ctx).Exec(holdSQL, holdArgs...).Error; err != nil {
				return err
			}
			close(locked)
			<-release
			if !commit {
				return errTenantHoldRollback
			}
			return nil
		})
	}()
	select {
	case <-locked:
	case err := <-held:
		require.FailNow(t, "持锁事务提前结束", "%v", err)
	}
	errs := make([]error, len(calls))
	var wg sync.WaitGroup
	for i, call := range calls {
		wg.Go(func() { errs[i] = call() })
	}
	require.Eventually(t, func() bool {
		var n int
		err := x.e.db.App.Conn(context.Background()).Raw(`SELECT count(*) FROM pg_stat_activity
WHERE datname = current_database() AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()`).Row().Scan(&n)
		return err == nil && n >= len(calls)
	}, 20*time.Second, 10*time.Millisecond, "请求未进入等锁状态")
	releaseOnce()
	if err := <-held; commit {
		require.NoError(t, err)
	} else {
		require.ErrorIs(t, err, errTenantHoldRollback)
	}
	wg.Wait()
	return errs
}

// tenantSubjectCount 返回 outbox 中 subject 的记录数（全部租户）。
func tenantSubjectCount(t *testing.T, x *tenantITEnv, subject string) int64 {
	t.Helper()
	var n int64
	require.NoError(t, x.e.db.App.Conn(context.Background()).
		Raw("SELECT count(*) FROM mq_outbox WHERE subject = ?", subject).Row().Scan(&n))
	return n
}

// tenantRevision 返回租户的 revision 与状态。
func tenantRevision(t *testing.T, x *tenantITEnv, id uuid.UUID) (int64, string) {
	t.Helper()
	var (
		rev   int64
		state string
	)
	require.NoError(t, x.e.db.App.Conn(context.Background()).
		Raw("SELECT revision, state FROM tenant WHERE id = ?", id).Row().Scan(&rev, &state))
	return rev, state
}

// tenantRaceCreate：4 个请求都通过事务外的编码预查后，在 uk_tenant_code 上等待测试事务的未提交占位行；占位行回滚后
// 先到者提交，其余在唯一索引上等待它提交后得到 TENANT_CODE_DUPLICATED（不重试、不死锁）。
func tenantRaceCreate(t *testing.T, x *tenantITEnv) {
	const code = "race-dup"
	before := tenantSubjectCount(t, x, "dom.iam.tenant.created")
	op := x.operator(t)
	calls := make([]func() error, 4)
	for i := range calls {
		calls[i] = func() error {
			_, err := x.tenants.CreateTenant(op, tenantITCreateReq(code, "basic"))
			return err
		}
	}
	errs := tenantRace(t, x, `INSERT INTO tenant (id, code, display_name, plan_code, storage_tier, created_by, updated_by)
VALUES (?, ?, 'hold', 'basic', 'd30', 'system:test', 'system:test')`, []any{uuid.Must(uuid.NewV7()), code}, false,
		calls...)
	ok := 0
	for _, err := range errs {
		if err == nil {
			ok++
			continue
		}
		assert.Equal(t, "TENANT_CODE_DUPLICATED", userITReason(err), "%v", err)
	}
	assert.Equal(t, 1, ok, "恰好一个成功")
	var n int64
	require.NoError(t, x.e.db.App.Conn(context.Background()).
		Raw("SELECT count(*) FROM tenant WHERE code = ?", code).Row().Scan(&n))
	assert.Equal(t, int64(1), n)
	assert.Equal(t, before+1, tenantSubjectCount(t, x, "dom.iam.tenant.created"))
}

// tenantRaceDisableEnable：10 个不带 etag 的停用 / 启用请求交替并发，在 tenant 行锁上串行：最终 revision 为 1 加
// 有效迁移次数，状态事件的 aggregate_version 两两不同、从 2 起连续，版本最大的事件与库中状态一致。
func tenantRaceDisableEnable(t *testing.T, x *tenantITEnv) {
	id := x.e.db.CreateTenant(t, testutil.TenantSpec{})
	name := "tenants/" + id.String()
	op := x.operator(t)
	calls := make([]func() error, 10)
	for i := range calls {
		calls[i] = func() error {
			if i%2 == 0 {
				_, err := x.tenants.DisableTenant(op, &iamv1.DisableTenantRequest{Name: name})
				return err
			}
			_, err := x.tenants.EnableTenant(op, &iamv1.EnableTenantRequest{Name: name})
			return err
		}
	}
	for _, err := range tenantRace(t, x, "SELECT id FROM tenant WHERE id = ? FOR UPDATE", []any{id}, true, calls...) {
		require.NoError(t, err)
	}
	type stateEvent struct {
		version  int64
		disabled bool
	}
	var events []stateEvent
	for subject, disabled := range map[string]bool{"dom.iam.tenant.disabled": true, "dom.iam.tenant.enabled": false} {
		for _, ev := range x.domainEvents(t, id, subject) {
			events = append(events, stateEvent{version: ev.GetAggregateVersion(), disabled: disabled})
		}
	}
	require.NotEmpty(t, events)
	slices.SortFunc(events, func(a, b stateEvent) int { return cmp.Compare(a.version, b.version) })
	for i, ev := range events {
		assert.Equal(t, int64(i+2), ev.version, "版本从 2 起连续、两两不同")
		if i > 0 {
			assert.NotEqual(t, events[i-1].disabled, ev.disabled, "相邻事件为一次有效迁移")
		}
	}
	rev, state := tenantRevision(t, x, id)
	assert.Equal(t, int64(1+len(events)), rev, "revision = 1 + 有效迁移次数")
	last := events[len(events)-1]
	assert.Equal(t, last.disabled, state == string(biz.TenantDisabled), "版本最大的事件与库中状态一致")
}

// tenantRaceUpdateDisable：改套餐与停用并发，在 tenant 行锁上串行：都成功，revision + 2，两条事件版本不同。
func tenantRaceUpdateDisable(t *testing.T, x *tenantITEnv) {
	id := x.e.db.CreateTenant(t, testutil.TenantSpec{Plan: "standard"})
	name := "tenants/" + id.String()
	op := x.operator(t)
	errs := tenantRace(t, x, "SELECT id FROM tenant WHERE id = ? FOR UPDATE", []any{id}, true,
		func() error {
			_, err := x.tenants.UpdateTenant(op, &iamv1.UpdateTenantRequest{
				Tenant: &iamv1.Tenant{Name: name, Plan: "plans/basic"},
			})
			return err
		},
		func() error {
			_, err := x.tenants.DisableTenant(op, &iamv1.DisableTenantRequest{Name: name})
			return err
		},
	)
	for _, err := range errs {
		require.NoError(t, err)
	}
	rev, state := tenantRevision(t, x, id)
	assert.Equal(t, int64(3), rev)
	assert.Equal(t, string(biz.TenantDisabled), state)
	updated := x.domainEvents(t, id, "dom.iam.tenant.updated")
	disabled := x.domainEvents(t, id, "dom.iam.tenant.disabled")
	require.Len(t, updated, 1)
	require.Len(t, disabled, 1)
	assert.ElementsMatch(t, []int64{2, 3},
		[]int64{updated[0].GetAggregateVersion(), disabled[0].GetAggregateVersion()}, "两条事件版本不同")
}

// tenantPolicyLock 是锁住租户 tenant_setting 行的持锁语句（UpdateSecurityPolicy 与部门、角色写路径的租户级串行锁）。
const tenantPolicyLock = "SELECT id FROM tenant_setting WHERE tenant_id = ? FOR UPDATE"

// tenantRacePolicyEtag：4 个带相同 etag 的 UpdateSecurityPolicy 在 tenant_setting 行锁上串行：先到者成功并递增
// revision，其余在锁内读到新的 revision，返回 CONFLICT（不重试、不死锁）；只记一条审计。
func tenantRacePolicyEtag(t *testing.T, x *tenantITEnv) {
	id := x.e.db.CreateTenant(t, testutil.TenantSpec{})
	padm := roleITPadm(t, x.e, id)
	client := iamv1.NewSecurityPolicyServiceClient(x.e.conn)
	cur, err := client.GetSecurityPolicy(padm, &iamv1.GetSecurityPolicyRequest{Name: "securityPolicy"})
	require.NoError(t, err)
	calls := make([]func() error, 4)
	for i := range calls {
		calls[i] = func() error {
			_, err := client.UpdateSecurityPolicy(padm, &iamv1.UpdateSecurityPolicyRequest{
				SecurityPolicy: &iamv1.SecurityPolicy{
					Etag: cur.GetEtag(), PasswordPolicy: &iamv1.SecurityPolicy_PasswordPolicy{MinLength: int32(13 + i)},
				},
			})
			return err
		}
	}
	ok := 0
	for _, err := range tenantRaceIn(t, x, id, tenantPolicyLock, []any{id}, true, calls...) {
		if err == nil {
			ok++
			continue
		}
		assert.Equal(t, errorx.ReasonConflict, userITReason(err), "%v", err)
	}
	assert.Equal(t, 1, ok, "恰好一个成功")
	assert.Len(t, policyITAudits(t.Context(), t, x.e, id), 1)
	after, err := client.GetSecurityPolicy(padm, &iamv1.GetSecurityPolicyRequest{Name: "securityPolicy"})
	require.NoError(t, err)
	assert.Equal(t, `"2"`, after.GetEtag())
}

// tenantRacePolicyVsDepartment：UpdateSecurityPolicy（带创建部门之前读到的 etag）与 CreateDepartment（递增
// org_tree_version，同样锁 tenant_setting）并发，二者在行锁上串行且都成功：版本递增不改变安全策略的 etag。之后再单独
// 创建一个部门，org_tree_version 递增而 etag 不变。
func tenantRacePolicyVsDepartment(t *testing.T, x *tenantITEnv) {
	id := x.e.db.CreateTenant(t, testutil.TenantSpec{})
	padm := roleITPadm(t, x.e, id)
	policies := iamv1.NewSecurityPolicyServiceClient(x.e.conn)
	depts := iamv1.NewDepartmentServiceClient(x.e.conn)
	get := &iamv1.GetSecurityPolicyRequest{Name: "securityPolicy"}
	cur, err := policies.GetSecurityPolicy(padm, get)
	require.NoError(t, err)
	createDept := func(name string) error {
		_, err := depts.CreateDepartment(padm, &iamv1.CreateDepartmentRequest{
			Department: &iamv1.Department{DisplayName: name},
		})
		return err
	}
	errs := tenantRaceIn(t, x, id, tenantPolicyLock, []any{id}, true,
		func() error {
			_, err := policies.UpdateSecurityPolicy(padm, &iamv1.UpdateSecurityPolicyRequest{
				SecurityPolicy: &iamv1.SecurityPolicy{
					Etag: cur.GetEtag(), PasswordPolicy: &iamv1.SecurityPolicy_PasswordPolicy{MinLength: 14},
				},
			})
			return err
		},
		func() error { return createDept("并发部门") },
	)
	for _, err := range errs {
		require.NoError(t, err)
	}
	updated, err := policies.GetSecurityPolicy(padm, get)
	require.NoError(t, err)
	assert.Equal(t, int32(14), updated.GetPasswordPolicy().GetMinLength())
	orgBefore := x.count(t, id, "SELECT org_tree_version FROM tenant_setting WHERE tenant_id = ?", id)

	require.NoError(t, createDept("之后的部门"))
	assert.Equal(t, orgBefore+1, x.count(t, id, "SELECT org_tree_version FROM tenant_setting WHERE tenant_id = ?", id))
	again, err := policies.GetSecurityPolicy(padm, get)
	require.NoError(t, err)
	assert.Equal(t, updated.GetEtag(), again.GetEtag(), "部门树版本递增不改变安全策略的 etag")
}
