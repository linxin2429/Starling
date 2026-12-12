//go:build integration

package data_test

import (
	"bytes"
	"context"
	"net/netip"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

type userEnv struct {
	*env
	repo   *data.UserRepo
	tenant uuid.UUID
}

func newUserEnv(t *testing.T) *userEnv {
	t.Helper()
	e := newEnv(t)
	return &userEnv{env: e, repo: data.NewUserRepo(e.data), tenant: e.d.CreateTenant(t, testutil.TenantSpec{})}
}

// run 在本租户的事务内执行 fn。
func (u *userEnv) run(ctx context.Context, fn func(ctx context.Context) error) error {
	return u.tx.InTx(ctx, u.tenant, fn)
}

// newUser 返回待插入的用户（字段按 InsertUsers 的约定由调用方填好）。
func (u *userEnv) newUser(username string, dept uuid.UUID, createdBy string) *biz.User {
	now := u.clk.Now().UTC()
	return &biz.User{
		ID: idgen.New(), TenantID: u.tenant, Username: username, DisplayName: "D " + username, DepartmentID: dept,
		State: biz.UserActive, PasswordHash: "h-" + username, PasswordUpdatedAt: now, PasswordChangeRequired: true,
		PasswordHistory: []string{"h-" + username}, AuthzVersion: 1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		CreatedBy: createdBy, UpdatedBy: createdBy,
	}
}

func (u *userEnv) insert(t *testing.T, users ...*biz.User) {
	t.Helper()
	require.NoError(t, u.run(t.Context(), func(ctx context.Context) error { return u.repo.InsertUsers(ctx, users) }))
}

// get 在独立事务中读取用户。
func (u *userEnv) get(t *testing.T, id uuid.UUID) (*biz.User, error) {
	t.Helper()
	var out *biz.User
	err := u.run(t.Context(), func(ctx context.Context) error {
		var err error
		out, err = u.repo.GetUser(ctx, u.tenant, id, biz.LockNone)
		return err
	})
	return out, err
}

// exec 在本租户事务中执行一条 SQL（准备认证流程维护的列、角色与绑定等）。
func (u *userEnv) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	require.NoError(t, u.run(t.Context(), func(ctx context.Context) error {
		return u.d.App.Conn(ctx).Exec(sql, args...).Error
	}))
}

// department 写入部门并返回 ID 与物化路径；parentPath 为空表示根部门。
func (u *userEnv) department(t *testing.T, parent uuid.UUID, parentPath string) (uuid.UUID, string) {
	t.Helper()
	id := idgen.New()
	path := biz.ChildDepartmentPath(parentPath, id)
	var parentID any
	if parent != uuid.Nil {
		parentID = parent
	}
	depth := len(path) / 33
	u.exec(t, `INSERT INTO department (id, tenant_id, parent_id, display_name, path, depth, created_by, updated_by)
VALUES (?, ?, ?, ?, ?, ?, 's', 's')`, id, u.tenant, parentID, "d-"+idgen.Compact(id), path, depth)
	return id, path
}

func userIDs(users []*biz.User) []uuid.UUID {
	out := make([]uuid.UUID, len(users))
	for i, x := range users {
		out[i] = x.ID
	}
	return out
}

func asUser(ctx context.Context, id uuid.UUID) context.Context {
	return principal.WithPrincipal(ctx, &principal.Principal{Type: principal.TypeUser, ID: id.String()})
}

func TestUserRepoReadWrite(t *testing.T) {
	u := newUserEnv(t)
	ctx := t.Context()
	ring, err := crypto.NewKeyring(1, map[uint32][]byte{1: crypto.GenerateKey()})
	require.NoError(t, err)
	envelope, err := crypto.NewEnvelope(crypto.NewLocalKMS(ring), crypto.NewMemoryDEKStore(), u.clk,
		crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	sealer, err := data.NewPIISealer(envelope, []byte("pii-hmac-key-0123456789abcdef0123"))
	require.NoError(t, err)

	dept, _ := u.department(t, uuid.Nil, "")
	alice, bob := u.newUser("alice", dept, "user:creator"), u.newUser("bob", uuid.Nil, "system:iam")
	pii := biz.UserPII{Email: "alice@example.com", Phone: "+8613800000000"}
	alice.PII, err = sealer.Seal(ctx, u.tenant, alice.ID, pii)
	require.NoError(t, err)
	// kalice 用于确认按登录名读取不做 Unicode 大小写折叠（开尔文符号 U+212A 的小写是 ASCII k）。
	kalice := u.newUser("kalice", uuid.Nil, "s")
	u.insert(t, alice, bob, kalice)

	got, err := u.get(t, alice.ID)
	require.NoError(t, err)
	assert.Equal(t, alice.PII, got.PII, "PII 列往返")
	assert.EqualValues(t, 1, got.PII.KeyVersion)
	opened, err := sealer.Open(ctx, u.tenant, alice.ID, got.PII)
	require.NoError(t, err)
	assert.Equal(t, pii, opened)
	assert.Equal(t, dept, got.DepartmentID)
	assert.Equal(t, []string{"h-alice"}, got.PasswordHistory)
	assert.True(t, got.CreatedAt.Equal(testNow))
	assert.True(t, got.PasswordUpdatedAt.Equal(testNow))
	got.CreatedAt, got.UpdatedAt, got.PasswordUpdatedAt = alice.CreatedAt, alice.UpdatedAt, alice.PasswordUpdatedAt
	assert.Equal(t, alice, got, "全部字段往返")
	assert.False(t, got.LastLoginIP.IsValid())

	gotBob, err := u.get(t, bob.ID)
	require.NoError(t, err)
	assert.Equal(t, uuid.Nil, gotBob.DepartmentID)
	assert.Equal(t, biz.SealedPII{}, gotBob.PII)

	missing := idgen.New()
	err = u.run(ctx, func(ctx context.Context) error {
		for _, lock := range []biz.LockMode{biz.LockNone, biz.LockKeyShare, biz.LockShare, biz.LockUpdate} {
			x, err := u.repo.GetUser(ctx, u.tenant, alice.ID, lock)
			require.NoError(t, err, lock)
			assert.Equal(t, alice.ID, x.ID)
		}
		_, err := u.repo.GetUser(ctx, u.tenant, alice.ID, biz.LockMode(99))
		require.ErrorContains(t, err, "未知的行锁模式")

		x, err := u.repo.GetUserByUsername(ctx, u.tenant, "alice", biz.LockUpdate)
		require.NoError(t, err)
		assert.Equal(t, alice.ID, x.ID, "按登录名读取")
		// 精确比较、不做大小写折叠（含 Unicode 折叠，如 K 的开尔文符号 U+212A）：规范化由 biz 负责。
		for _, name := range []string{"ghost", "ALICE", "Alice", "Kalice"} {
			_, err = u.repo.GetUserByUsername(ctx, u.tenant, name, biz.LockNone)
			require.ErrorIs(t, err, biz.ErrUserNotFound, name)
			assert.Empty(t, errorx.From(err).Metadata(), "不携带未登记的 metadata（errors.proto 只登记 user_id）")
		}
		x, err = u.repo.GetUserByUsername(ctx, u.tenant, "kalice", biz.LockNone)
		require.NoError(t, err)
		assert.Equal(t, kalice.ID, x.ID)

		_, err = u.repo.GetUser(ctx, u.tenant, missing, biz.LockNone)
		require.ErrorIs(t, err, biz.ErrUserNotFound)
		assert.Equal(t, missing.String(), errorx.From(err).Metadata()["user_id"])

		list, err := u.repo.GetUsers(ctx, u.tenant, []uuid.UUID{bob.ID, missing, alice.ID})
		require.NoError(t, err)
		want := []uuid.UUID{alice.ID, bob.ID}
		slices.SortFunc(want, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
		assert.Equal(t, want, userIDs(list), "按 ID 升序，不存在的被省略")
		list, err = u.repo.GetUsers(ctx, u.tenant, nil)
		require.NoError(t, err)
		assert.Empty(t, list)
		return nil
	})
	require.NoError(t, err)

	// 认证流程写入的 inet 列读为 netip.Addr。
	for _, ip := range []string{"10.1.2.3", "2001:db8::1"} {
		u.exec(t, "UPDATE iam_user SET last_login_ip = ?::inet, last_login_at = ? WHERE id = ?", ip, testNow, bob.ID)
		got, err := u.get(t, bob.ID)
		require.NoError(t, err)
		assert.Equal(t, netip.MustParseAddr(ip), got.LastLoginIP)
		require.NotNil(t, got.LastLoginAt)
	}

	admin := idgen.New()
	actx := asUser(ctx, admin)
	run := func(fn func(ctx context.Context) (*biz.User, error)) *biz.User {
		t.Helper()
		var out *biz.User
		require.NoError(t, u.run(actx, func(ctx context.Context) error {
			var err error
			out, err = fn(ctx)
			return err
		}))
		return out
	}

	// UpdateUser：显示名、PII 整体替换（只剩手机号）、移出部门。
	u.clk.Advance(time.Minute)
	phoneOnly, err := sealer.Seal(ctx, u.tenant, alice.ID, biz.UserPII{Phone: "+8613900000000"})
	require.NoError(t, err)
	name, noDept := "Alice", uuid.Nil
	got = run(func(ctx context.Context) (*biz.User, error) {
		return u.repo.UpdateUser(ctx, u.tenant, alice.ID, biz.UserPatch{
			DisplayName: &name, PII: &phoneOnly, DepartmentID: &noDept,
		})
	})
	assert.Equal(t, "Alice", got.DisplayName)
	assert.Equal(t, phoneOnly, got.PII)
	assert.Nil(t, got.PII.EmailCipher)
	assert.Equal(t, uuid.Nil, got.DepartmentID)
	assert.Equal(t, int64(2), got.Revision)
	assert.Equal(t, "user:"+admin.String(), got.UpdatedBy)
	assert.True(t, got.UpdatedAt.Equal(testNow.Add(time.Minute)))
	assert.Equal(t, "user:creator", got.CreatedBy)

	// 只改部门，其余列不变；清空 PII 时 pii_key_version 为 NULL。
	got = run(func(ctx context.Context) (*biz.User, error) {
		return u.repo.UpdateUser(ctx, u.tenant, alice.ID, biz.UserPatch{DepartmentID: &dept})
	})
	assert.Equal(t, dept, got.DepartmentID)
	assert.Equal(t, "Alice", got.DisplayName)
	assert.Equal(t, phoneOnly, got.PII)
	got = run(func(ctx context.Context) (*biz.User, error) {
		return u.repo.UpdateUser(ctx, u.tenant, alice.ID, biz.UserPatch{PII: &biz.SealedPII{}})
	})
	assert.Equal(t, biz.SealedPII{}, got.PII)
	assert.Equal(t, int64(4), got.Revision)

	got = run(func(ctx context.Context) (*biz.User, error) {
		return u.repo.SetUserState(ctx, u.tenant, alice.ID, biz.UserDisabled)
	})
	assert.Equal(t, biz.UserDisabled, got.State)
	assert.Equal(t, int64(5), got.Revision)

	// SetPassword：哈希、历史、修改时间、是否需改密，revision + 1。
	u.clk.Advance(time.Hour)
	got = run(func(ctx context.Context) (*biz.User, error) {
		return u.repo.SetPassword(ctx, u.tenant, alice.ID, biz.PasswordChange{
			Hash: "h2", History: []string{"h2", "h-alice"}, ChangeRequired: false,
		})
	})
	assert.Equal(t, "h2", got.PasswordHash)
	assert.Equal(t, []string{"h2", "h-alice"}, got.PasswordHistory)
	assert.True(t, got.PasswordUpdatedAt.Equal(u.clk.Now()))
	assert.False(t, got.PasswordChangeRequired)
	assert.Equal(t, int64(6), got.Revision)
	updatedAt := got.UpdatedAt

	// ClearLockout：只清认证流程维护的列，不改 revision、updated_at、updated_by。
	u.exec(t, "UPDATE iam_user SET locked_until = ?, failed_login_count = 5, failed_window_start = ? WHERE id = ?",
		testNow.Add(2*time.Hour), testNow, alice.ID)
	u.clk.Advance(time.Minute)
	got = run(func(ctx context.Context) (*biz.User, error) {
		return u.repo.ClearLockout(asUser(ctx, idgen.New()), u.tenant, alice.ID)
	})
	assert.Nil(t, got.LockedUntil)
	assert.Nil(t, got.FailedWindowStart)
	assert.Zero(t, got.FailedLoginCount)
	assert.Equal(t, int64(6), got.Revision)
	assert.Equal(t, "user:"+admin.String(), got.UpdatedBy)
	assert.True(t, got.UpdatedAt.Equal(updatedAt))

	// SoftDeleteUser：清空部门与全部 PII 列，之后读取与写入都视为不存在。
	withPII, err := sealer.Seal(ctx, u.tenant, alice.ID, pii)
	require.NoError(t, err)
	run(func(ctx context.Context) (*biz.User, error) {
		return u.repo.UpdateUser(ctx, u.tenant, alice.ID, biz.UserPatch{PII: &withPII})
	})
	got = run(func(ctx context.Context) (*biz.User, error) {
		return u.repo.SoftDeleteUser(ctx, u.tenant, alice.ID)
	})
	require.NotNil(t, got.DeletedAt)
	assert.True(t, got.DeletedAt.Equal(u.clk.Now()))
	assert.Equal(t, uuid.Nil, got.DepartmentID)
	assert.Equal(t, biz.SealedPII{}, got.PII)
	assert.Equal(t, int64(8), got.Revision)
	var rawNulls bool
	require.NoError(t, u.run(ctx, func(ctx context.Context) error {
		return u.d.App.Conn(ctx).Raw(`SELECT email_cipher IS NULL AND phone_cipher IS NULL AND email_hmac IS NULL
AND phone_hmac IS NULL AND pii_key_version IS NULL AND department_id IS NULL FROM iam_user WHERE id = ?`, alice.ID).
			Row().Scan(&rawNulls)
	}))
	assert.True(t, rawNulls, "库中 PII 与部门列为 NULL")

	writes := map[string]func(ctx context.Context, id uuid.UUID) (*biz.User, error){
		"UpdateUser": func(ctx context.Context, id uuid.UUID) (*biz.User, error) {
			return u.repo.UpdateUser(ctx, u.tenant, id, biz.UserPatch{DisplayName: &name})
		},
		"SetUserState": func(ctx context.Context, id uuid.UUID) (*biz.User, error) {
			return u.repo.SetUserState(ctx, u.tenant, id, biz.UserActive)
		},
		"SetPassword": func(ctx context.Context, id uuid.UUID) (*biz.User, error) {
			return u.repo.SetPassword(ctx, u.tenant, id, biz.PasswordChange{Hash: "x", History: []string{"x"}})
		},
		"ClearLockout": func(ctx context.Context, id uuid.UUID) (*biz.User, error) {
			return u.repo.ClearLockout(ctx, u.tenant, id)
		},
		"SoftDeleteUser": func(ctx context.Context, id uuid.UUID) (*biz.User, error) {
			return u.repo.SoftDeleteUser(ctx, u.tenant, id)
		},
		"GetUser": func(ctx context.Context, id uuid.UUID) (*biz.User, error) {
			return u.repo.GetUser(ctx, u.tenant, id, biz.LockUpdate)
		},
	}
	for op, fn := range writes {
		for _, id := range []uuid.UUID{alice.ID, missing} {
			err := u.run(ctx, func(ctx context.Context) error { _, err := fn(ctx, id); return err })
			require.ErrorIs(t, err, biz.ErrUserNotFound, op)
			assert.Equal(t, id.String(), errorx.From(err).Metadata()["user_id"], op)
		}
	}
	err = u.run(ctx, func(ctx context.Context) error {
		_, err := u.repo.GetUserByUsername(ctx, u.tenant, "alice", biz.LockNone)
		require.ErrorIs(t, err, biz.ErrUserNotFound, "已删除用户按登录名不可见")
		list, err := u.repo.GetUsers(ctx, u.tenant, []uuid.UUID{alice.ID, bob.ID})
		require.NoError(t, err)
		assert.Equal(t, []uuid.UUID{bob.ID}, userIDs(list))
		return nil
	})
	require.NoError(t, err)
}

func TestUserRepoUsernameDuplicated(t *testing.T) {
	u := newUserEnv(t)
	ctx := t.Context()
	alice := u.newUser("alice", uuid.Nil, "s")
	u.insert(t, alice)

	for name, c := range map[string]struct {
		batch []*biz.User
		dup   string
	}{
		"单个":     {[]*biz.User{u.newUser("alice", uuid.Nil, "s")}, "alice"},
		"批量":     {[]*biz.User{u.newUser("carol", uuid.Nil, "s"), u.newUser("alice", uuid.Nil, "s")}, "alice"},
		"批量首个":   {[]*biz.User{u.newUser("alice", uuid.Nil, "s"), u.newUser("dave", uuid.Nil, "s")}, "alice"},
		"批量内部重复": {[]*biz.User{u.newUser("zed", uuid.Nil, "s"), u.newUser("zed", uuid.Nil, "s")}, "zed"},
	} {
		err := u.run(ctx, func(ctx context.Context) error { return u.repo.InsertUsers(ctx, c.batch) })
		require.ErrorIs(t, err, biz.ErrUsernameDuplicated, name)
		assert.Equal(t, c.dup, errorx.From(err).Metadata()["username"], name)
	}

	// 并发创建同名用户：后到者等待先到者提交，随后得到 ErrUsernameDuplicated。
	held := make(chan struct{})
	release, open := holdGate(t)
	first := goTx(ctx, u, func(ctx context.Context) error {
		defer close(held)
		if err := u.repo.InsertUsers(ctx, []*biz.User{u.newUser("frank", uuid.Nil, "s")}); err != nil {
			return err
		}
		held <- struct{}{}
		<-release
		return nil
	})
	<-held
	second := goTx(ctx, u, func(ctx context.Context) error {
		return u.repo.InsertUsers(ctx, []*biz.User{u.newUser("frank", uuid.Nil, "s")})
	})
	waitForLockWaiter(t, u)
	open()
	require.NoError(t, <-first)
	err := <-second
	require.ErrorIs(t, err, biz.ErrUsernameDuplicated)
	assert.Equal(t, "frank", errorx.From(err).Metadata()["username"])

	// 一条多值 INSERT 写入多行；全部失败的批次没有留下任何行。
	batch := []*biz.User{u.newUser("carol", uuid.Nil, "s"), u.newUser("dave", uuid.Nil, "s"), u.newUser("erin", uuid.Nil, "s")}
	u.insert(t, batch...)
	require.NoError(t, u.run(ctx, func(ctx context.Context) error { return u.repo.InsertUsers(ctx, nil) }))
	var n int64
	require.NoError(t, u.run(ctx, func(ctx context.Context) error {
		var err error
		n, err = u.repo.CountUsers(ctx, u.tenant, nil, biz.OrgScope{All: true})
		return err
	}))
	assert.Equal(t, int64(5), n, "alice、frank 与本批三个；失败批次中的 carol 等随事务回滚")

	// 软删除后登录名可复用。
	require.NoError(t, u.run(ctx, func(ctx context.Context) error {
		_, err := u.repo.SoftDeleteUser(ctx, u.tenant, alice.ID)
		return err
	}))
	again := u.newUser("alice", uuid.Nil, "s")
	u.insert(t, again)
	got, err := u.get(t, again.ID)
	require.NoError(t, err)
	assert.Equal(t, "alice", got.Username)
}

func TestUserRepoListScope(t *testing.T) {
	u := newUserEnv(t)
	ctx := t.Context()
	a, aPath := u.department(t, uuid.Nil, "")
	a1, a1Path := u.department(t, a, aPath)
	a11, _ := u.department(t, a1, a1Path)
	b, _ := u.department(t, uuid.Nil, "")
	users := map[string]*biz.User{
		"ua":    u.newUser("ua", a, "user:other"),
		"ua1":   u.newUser("ua1", a1, "user:other"),
		"ua11":  u.newUser("ua11", a11, "user:other"),
		"ub":    u.newUser("ub", b, "user:other"),
		"none":  u.newUser("none", uuid.Nil, "user:me"),
		"none2": u.newUser("none2", uuid.Nil, "user:other"),
		"mine":  u.newUser("mine", b, "user:me"),
	}
	for _, x := range users {
		u.insert(t, x)
	}
	deleted := u.newUser("gone", a1, "user:me")
	u.insert(t, deleted)
	require.NoError(t, u.run(ctx, func(ctx context.Context) error {
		_, err := u.repo.SoftDeleteUser(ctx, u.tenant, deleted.ID)
		return err
	}))

	cases := []struct {
		name  string
		scope biz.OrgScope
		want  []string
	}{
		{"全部", biz.OrgScope{All: true}, []string{"ua", "ua1", "ua11", "ub", "none", "none2", "mine"}},
		{"子树", biz.OrgScope{SubtreeRoots: []uuid.UUID{a1}}, []string{"ua1", "ua11"}},
		{"根子树", biz.OrgScope{SubtreeRoots: []uuid.UUID{a}}, []string{"ua", "ua1", "ua11"}},
		{"不存在的根", biz.OrgScope{SubtreeRoots: []uuid.UUID{idgen.New()}}, nil},
		{"精确部门", biz.OrgScope{Departments: []uuid.UUID{a, b}}, []string{"ua", "ub", "mine"}},
		{"仅本人（含无部门）", biz.OrgScope{CreatedBy: "user:me"}, []string{"none", "mine"}},
		{
			"组合为 OR",
			biz.OrgScope{SubtreeRoots: []uuid.UUID{a11}, Departments: []uuid.UUID{a}, CreatedBy: "user:me"},
			[]string{"ua11", "ua", "none", "mine"},
		},
		{"空约束看不到任何数据", biz.OrgScope{}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			want := make([]uuid.UUID, 0, len(c.want))
			for _, k := range c.want {
				want = append(want, users[k].ID)
			}
			require.NoError(t, u.run(ctx, func(ctx context.Context) error {
				list, err := u.repo.ListUsers(ctx, u.tenant, listing.Query{}, c.scope)
				require.NoError(t, err)
				assert.ElementsMatch(t, want, userIDs(list))
				n, err := u.repo.CountUsers(ctx, u.tenant, nil, c.scope)
				require.NoError(t, err)
				assert.Equal(t, int64(len(want)), n)
				return nil
			}))
		})
	}
}

func TestUserRepoListFilterOrderPage(t *testing.T) {
	u := newUserEnv(t)
	ctx := t.Context()
	dept, _ := u.department(t, uuid.Nil, "")
	// 登录名列使用库的默认排序规则：取 a_b / acx 这类在 C 与语言排序规则下顺序一致的名字。
	names := []string{"a_b", "acx", "bob", "carol"}
	all := make([]*biz.User, 0, len(names))
	for _, name := range names {
		x := u.newUser(name, uuid.Nil, "s")
		if name == "bob" {
			x.DepartmentID, x.DisplayName = dept, "Builder"
		}
		u.insert(t, x)
		all = append(all, x)
		u.clk.Advance(time.Second)
	}
	ax, acx, bob, carol := all[0], all[1], all[2], all[3]
	require.NoError(t, u.run(ctx, func(ctx context.Context) error {
		_, err := u.repo.SetUserState(ctx, u.tenant, carol.ID, biz.UserDisabled)
		return err
	}))

	eq := func(field, value string) listing.FilterCondition {
		return listing.FilterCondition{Field: field, Op: listing.OpEq, Value: value}
	}
	prefix := func(field, value string) listing.FilterCondition {
		return listing.FilterCondition{Field: field, Op: listing.OpEq, Value: value, Prefix: true}
	}
	cases := []struct {
		name string
		q    listing.Query
		want []*biz.User
	}{
		{"默认创建时间倒序", listing.Query{}, []*biz.User{carol, bob, acx, ax}},
		{"登录名升序", listing.Query{OrderBy: []listing.OrderField{{Field: "username"}}}, []*biz.User{ax, acx, bob, carol}},
		{"登录名降序", listing.Query{OrderBy: []listing.OrderField{{Field: "username", Desc: true}}}, []*biz.User{carol, bob, acx, ax}},
		{"创建时间升序", listing.Query{OrderBy: []listing.OrderField{{Field: "create_time"}}}, []*biz.User{ax, acx, bob, carol}},
		{"状态", listing.Query{Filter: []listing.FilterCondition{eq("state", "STATE_DISABLED")}}, []*biz.User{carol}},
		{"部门", listing.Query{Filter: []listing.FilterCondition{eq("department", dept.String())}}, []*biz.User{bob}},
		{"登录名前缀（转义 _）", listing.Query{Filter: []listing.FilterCondition{prefix("username", "a_")}}, []*biz.User{ax}},
		{"登录名精确", listing.Query{Filter: []listing.FilterCondition{eq("username", "acx")}}, []*biz.User{acx}},
		{"显示名前缀", listing.Query{Filter: []listing.FilterCondition{prefix("display_name", "Bui")}}, []*biz.User{bob}},
		{
			"创建时间区间",
			listing.Query{Filter: []listing.FilterCondition{{
				Field: "create_time", Op: listing.OpGe, Value: testNow.Add(2 * time.Second).Format(time.RFC3339Nano),
			}}},
			[]*biz.User{carol, bob},
		},
		{"组合过滤", listing.Query{Filter: []listing.FilterCondition{eq("state", "STATE_ACTIVE"), prefix("username", "a")}}, []*biz.User{acx, ax}},
		{"分页", listing.Query{Page: listing.Page{Offset: 1, Limit: 2}}, []*biz.User{bob, acx}},
		{"越过末尾", listing.Query{Page: listing.Page{Offset: 10, Limit: 2}}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			require.NoError(t, u.run(ctx, func(ctx context.Context) error {
				list, err := u.repo.ListUsers(ctx, u.tenant, c.q, biz.OrgScope{All: true})
				require.NoError(t, err)
				assert.Equal(t, userIDs(c.want), userIDs(list))
				if c.q.Page.Offset == 0 {
					n, err := u.repo.CountUsers(ctx, u.tenant, c.q.Filter, biz.OrgScope{All: true})
					require.NoError(t, err)
					assert.Equal(t, int64(len(c.want)), n)
				}
				return nil
			}))
		})
	}

	invalid := []listing.Query{
		{Filter: []listing.FilterCondition{eq("password_hash", "x")}},
		{Filter: []listing.FilterCondition{eq("state", "active")}},
		{Filter: []listing.FilterCondition{eq("department", "not-a-uuid")}},
		{OrderBy: []listing.OrderField{{Field: "display_name"}}},
	}
	for _, q := range invalid {
		err := u.run(ctx, func(ctx context.Context) error {
			_, err := u.repo.ListUsers(ctx, u.tenant, q, biz.OrgScope{All: true})
			return err
		})
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "%+v", q)
	}
	err := u.run(ctx, func(ctx context.Context) error {
		_, err := u.repo.CountUsers(ctx, u.tenant, invalid[0].Filter, biz.OrgScope{All: true})
		return err
	})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
}

func TestUserRepoCountActiveUsersWithTemplate(t *testing.T) {
	u := newUserEnv(t)
	ctx := t.Context()
	adminRole, customRole := idgen.New(), idgen.New()
	u.exec(t, `INSERT INTO role (id, tenant_id, code, display_name, template_code, data_scope, created_by, updated_by)
VALUES (?, ?, 'tenant_admin', 'A', 'tenant_admin', 'all', 's', 's'), (?, ?, 'custom', 'C', NULL, 'all', 's', 's')`,
		adminRole, u.tenant, customRole, u.tenant)
	a1, a2 := u.newUser("a1", uuid.Nil, "s"), u.newUser("a2", uuid.Nil, "s")
	disabled, gone, plain := u.newUser("dis", uuid.Nil, "s"), u.newUser("gone", uuid.Nil, "s"), u.newUser("plain", uuid.Nil, "s")
	disabled.State = biz.UserDisabled
	u.insert(t, a1, a2, disabled, gone, plain)
	bind := func(subjectType string, subject, role uuid.UUID) {
		u.exec(t, `INSERT INTO role_binding (id, tenant_id, subject_type, subject_id, role_id, created_by, updated_by)
VALUES (?, ?, ?, ?, ?, 's', 's')`, idgen.New(), u.tenant, subjectType, subject, role)
	}
	bind("user", a1.ID, adminRole)
	bind("user", a1.ID, customRole)
	bind("user", a2.ID, adminRole)
	bind("user", disabled.ID, adminRole)
	bind("user", gone.ID, adminRole)
	bind("user", plain.ID, customRole)
	bind("app", plain.ID, adminRole) // 应用绑定不计入（主体 ID 与用户相同也不计）
	require.NoError(t, u.run(ctx, func(ctx context.Context) error {
		_, err := u.repo.SoftDeleteUser(ctx, u.tenant, gone.ID)
		return err
	}))

	require.NoError(t, u.run(ctx, func(ctx context.Context) error {
		n, err := u.repo.CountActiveUsersWithTemplate(ctx, u.tenant, "tenant_admin")
		require.NoError(t, err)
		assert.Equal(t, int64(2), n, "只计 active 且未删除的用户，按用户去重")
		n, err = u.repo.CountActiveUsersWithTemplate(ctx, u.tenant, "tenant_viewer")
		require.NoError(t, err)
		assert.Zero(t, n)
		return nil
	}))
}

func TestUserRepoRLS(t *testing.T) {
	u := newUserEnv(t)
	ctx := t.Context()
	x := u.newUser("alice", uuid.Nil, "s")
	u.insert(t, x)
	other := u.d.CreateTenant(t, testutil.TenantSpec{})

	err := u.tx.InTx(ctx, other, func(ctx context.Context) error {
		_, err := u.repo.GetUser(ctx, u.tenant, x.ID, biz.LockNone)
		require.ErrorIs(t, err, biz.ErrUserNotFound, "跨租户读取不可见")
		_, err = u.repo.GetUserByUsername(ctx, u.tenant, "alice", biz.LockNone)
		require.ErrorIs(t, err, biz.ErrUserNotFound)
		list, err := u.repo.GetUsers(ctx, u.tenant, []uuid.UUID{x.ID})
		require.NoError(t, err)
		assert.Empty(t, list)
		list, err = u.repo.ListUsers(ctx, u.tenant, listing.Query{}, biz.OrgScope{All: true})
		require.NoError(t, err)
		assert.Empty(t, list)
		_, err = u.repo.SetUserState(ctx, u.tenant, x.ID, biz.UserDisabled)
		require.ErrorIs(t, err, biz.ErrUserNotFound, "跨租户不能修改")
		return nil
	})
	require.NoError(t, err)
	err = u.tx.InTx(ctx, other, func(ctx context.Context) error {
		return u.repo.InsertUsers(ctx, []*biz.User{u.newUser("mallory", uuid.Nil, "s")})
	})
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "不能写入其他租户的用户")
	got, err := u.get(t, x.ID)
	require.NoError(t, err)
	assert.Equal(t, biz.UserActive, got.State)
}

// 行锁语义：持有方在事务中按 hold 加锁后保持，竞争方以 lock_timeout 执行 op；需要等待的组合以 55P03 失败，
// 不需要等待的立即完成（锁超时只在确实等待时触发，结果与时序无关）。
func TestUserRepoRowLocks(t *testing.T) {
	u := newUserEnv(t)
	ctx := t.Context()
	read := func(lock biz.LockMode) func(ctx context.Context, id uuid.UUID) error {
		return func(ctx context.Context, id uuid.UUID) error {
			_, err := u.repo.GetUser(ctx, u.tenant, id, lock)
			return err
		}
	}
	softDelete := func(ctx context.Context, id uuid.UUID) error {
		_, err := u.repo.SoftDeleteUser(ctx, u.tenant, id)
		return err
	}
	cases := []struct {
		name    string
		hold    biz.LockMode
		op      func(ctx context.Context, id uuid.UUID) error
		blocked bool
	}{
		{"FOR UPDATE 互斥", biz.LockUpdate, read(biz.LockUpdate), true},
		{"FOR UPDATE 阻塞 FOR KEY SHARE", biz.LockUpdate, read(biz.LockKeyShare), true},
		{"FOR UPDATE 不阻塞普通读", biz.LockUpdate, read(biz.LockNone), false},
		{"FOR SHARE 共享", biz.LockShare, read(biz.LockShare), false},
		{"FOR SHARE 阻塞软删除", biz.LockShare, softDelete, true},
		{"FOR KEY SHARE 不阻塞软删除", biz.LockKeyShare, softDelete, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			x := u.newUser("u"+idgen.Compact(idgen.New())[20:], uuid.Nil, "s")
			require.NoError(t, u.run(ctx, func(ctx context.Context) error {
				return u.repo.InsertUsers(ctx, []*biz.User{x})
			}))
			held := make(chan struct{})
			release, open := holdGate(t)
			holder := goTx(ctx, u, func(ctx context.Context) error {
				_, err := u.repo.GetUser(ctx, u.tenant, x.ID, c.hold)
				close(held)
				if err != nil {
					return err
				}
				<-release
				return nil
			})
			<-held
			err := u.run(ctx, func(ctx context.Context) error {
				if err := u.d.App.Conn(ctx).Exec("SET LOCAL lock_timeout = '200ms'").Error; err != nil {
					return err
				}
				return c.op(ctx, x.ID)
			})
			open()
			require.NoError(t, <-holder)
			if c.blocked {
				assert.Equal(t, db.SQLStateLockNotAvailable, db.SQLState(err), "应等待持有方释放：%v", err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// FOR UPDATE 串行化：等待方在持有方提交后才读到行，且读到的是提交后的版本。
func TestUserRepoLockUpdateSerializes(t *testing.T) {
	u := newUserEnv(t)
	x := u.newUser("alice", uuid.Nil, "s")
	u.insert(t, x)

	held := make(chan struct{})
	release, open := holdGate(t)
	holder := goTx(t.Context(), u, func(ctx context.Context) error {
		defer close(held)
		if _, err := u.repo.GetUser(ctx, u.tenant, x.ID, biz.LockUpdate); err != nil {
			return err
		}
		if _, err := u.repo.SetUserState(ctx, u.tenant, x.ID, biz.UserDisabled); err != nil {
			return err
		}
		held <- struct{}{}
		<-release
		return nil
	})
	<-held
	waited := make(chan *biz.User, 1)
	waiter := goTx(t.Context(), u, func(ctx context.Context) error {
		got, err := u.repo.GetUser(ctx, u.tenant, x.ID, biz.LockUpdate)
		waited <- got
		return err
	})
	// 等待方确实在等行锁（pg_stat_activity 的等待事件），再让持有方提交。
	waitForLockWaiter(t, u)
	select {
	case <-waited:
		t.Fatal("等待方不应在持有方提交前返回")
	default:
	}
	open()
	require.NoError(t, <-holder)
	require.NoError(t, <-waiter)
	got := <-waited
	require.NotNil(t, got)
	assert.Equal(t, biz.UserDisabled, got.State)
	assert.Equal(t, int64(2), got.Revision)
}

// waitForLockWaiter 等到测试库中有会话在等待锁（pg_stat_activity 的等待事件），用于确认竞争方已被阻塞。
func waitForLockWaiter(t *testing.T, u *userEnv) {
	t.Helper()
	require.Eventually(t, func() bool {
		var n int
		err := u.d.App.Conn(t.Context()).Raw(`SELECT count(*) FROM pg_stat_activity
WHERE datname = current_database() AND wait_event_type = 'Lock'`).Row().Scan(&n)
		return err == nil && n > 0
	}, 10*time.Second, 10*time.Millisecond)
}

// holdGate 返回持有方等待的放行通道与只生效一次的放行函数。放行函数同时注册到 t.Cleanup：测试在放行前失败
// （FailNow）时，持有方的事务也会结束并归还连接，连接池才能关闭，测试干净地失败而不是挂到超时。
func holdGate(t *testing.T) (release <-chan struct{}, open func()) {
	t.Helper()
	ch := make(chan struct{})
	open = sync.OnceFunc(func() { close(ch) })
	t.Cleanup(open)
	return ch, open
}

// goTx 在新 goroutine 中以本租户事务执行 fn，返回接收结果的通道（调用方负责读取，作为 goroutine 的退出路径）。
func goTx(ctx context.Context, u *userEnv, fn func(ctx context.Context) error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- u.run(ctx, fn) }()
	return done
}
