//go:build integration

package data_test

import (
	"bytes"
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

type sessionEnv struct {
	*userEnv
	repo    *data.SessionRepo
	cleanup *data.SessionCleanupRepo
}

func newSessionEnv(t *testing.T) *sessionEnv {
	t.Helper()
	u := newUserEnv(t)
	return &sessionEnv{userEnv: u, repo: data.NewSessionRepo(u.data), cleanup: data.NewSessionCleanupRepo(u.data)}
}

// newSession 返回待插入的 active 会话：创建于 created，空闲与绝对过期时间分别为 idle、absolute。
func (s *sessionEnv) newSession(userID uuid.UUID, created, idle, absolute time.Time) *biz.Session {
	return &biz.Session{
		ID: idgen.NewV7At(created), TenantID: s.tenant, UserID: userID, State: biz.SessionActive,
		AuthMethods: []string{"pwd"}, RefreshSalt: bytes.Repeat([]byte{0x5a}, 32), RefreshGeneration: 1,
		RefreshedAt: created, IdleExpireAt: idle, AbsoluteExpireAt: absolute, Revision: 1, CreatedAt: created,
		UpdatedAt: created, CreatedBy: "user:" + userID.String(), UpdatedBy: "user:" + userID.String(),
	}
}

// live 返回 created 时刻创建、now 时仍有效的会话（空闲 1 小时后、绝对 8 小时后过期）。
func (s *sessionEnv) live(userID uuid.UUID, created time.Time) *biz.Session {
	return s.newSession(userID, created, testNow.Add(time.Hour), testNow.Add(8*time.Hour))
}

func (s *sessionEnv) insertSessions(t *testing.T, sessions ...*biz.Session) {
	t.Helper()
	require.NoError(t, s.run(t.Context(), func(ctx context.Context) error {
		for _, x := range sessions {
			if err := s.repo.InsertSession(ctx, x); err != nil {
				return err
			}
		}
		return nil
	}))
}

func (s *sessionEnv) getSession(t *testing.T, id uuid.UUID) (*biz.Session, error) {
	t.Helper()
	var out *biz.Session
	err := s.run(t.Context(), func(ctx context.Context) error {
		var err error
		out, err = s.repo.GetSession(ctx, s.tenant, id, biz.LockNone)
		return err
	})
	return out, err
}

// requireSessionEqual 比较会话的全部字段（时间按时刻比较）。
func requireSessionEqual(t *testing.T, want, got *biz.Session) {
	t.Helper()
	require.NotNil(t, got)
	for name, pair := range map[string][2]time.Time{
		"refreshed_at": {want.RefreshedAt, got.RefreshedAt}, "idle_expire_at": {want.IdleExpireAt, got.IdleExpireAt},
		"absolute_expire_at": {want.AbsoluteExpireAt, got.AbsoluteExpireAt}, "created_at": {want.CreatedAt, got.CreatedAt},
		"updated_at": {want.UpdatedAt, got.UpdatedAt},
	} {
		assert.True(t, pair[0].Equal(pair[1]), "%s: %s != %s", name, pair[0], pair[1])
	}
	if want.RevokedAt == nil {
		assert.Nil(t, got.RevokedAt)
	} else {
		require.NotNil(t, got.RevokedAt)
		assert.True(t, want.RevokedAt.Equal(*got.RevokedAt))
	}
	w, g := want.Clone(), got.Clone()
	w.RefreshedAt, w.IdleExpireAt, w.AbsoluteExpireAt, w.CreatedAt, w.UpdatedAt, w.RevokedAt =
		g.RefreshedAt, g.IdleExpireAt, g.AbsoluteExpireAt, g.CreatedAt, g.UpdatedAt, g.RevokedAt
	assert.Equal(t, w, g)
}

func sessionIDs(sessions []*biz.Session) []uuid.UUID {
	out := make([]uuid.UUID, len(sessions))
	for i, s := range sessions {
		out[i] = s.ID
	}
	return out
}

func TestSessionRepoRoundTrip(t *testing.T) {
	s := newSessionEnv(t)
	user := idgen.New()
	full := s.live(user, testNow.Add(-time.Hour))
	full.ClientIP = netip.MustParseAddr("192.0.2.10")
	full.UserAgent = "Mozilla/5.0 测试"
	full.RefreshGeneration = 4
	revokedAt := testNow.Add(-time.Minute)
	full.State, full.RevokedAt, full.RevokeReason, full.Revision = biz.SessionRevoked, &revokedAt, "logout", 2
	bare := s.live(user, testNow.Add(-2*time.Hour))
	bare.AuthMethods = nil
	v6 := s.live(user, testNow.Add(-3*time.Hour))
	v6.ClientIP = netip.MustParseAddr("2001:db8::1")
	s.insertSessions(t, full, bare, v6)

	got, err := s.getSession(t, full.ID)
	require.NoError(t, err)
	requireSessionEqual(t, full, got)

	got, err = s.getSession(t, bare.ID)
	require.NoError(t, err)
	assert.False(t, got.ClientIP.IsValid(), "client_ip 为空")
	assert.Empty(t, got.AuthMethods)
	assert.Empty(t, got.RevokeReason)
	assert.Nil(t, got.RevokedAt)
	bare.AuthMethods = got.AuthMethods
	requireSessionEqual(t, bare, got)

	got, err = s.getSession(t, v6.ID)
	require.NoError(t, err)
	assert.Equal(t, v6.ClientIP, got.ClientIP)

	missing := idgen.New()
	_, err = s.getSession(t, missing)
	require.ErrorIs(t, err, biz.ErrSessionNotFound)
	assert.Equal(t, missing.String(), errorx.From(err).Metadata()["session_id"])

	// RLS：其他租户上下文读不到（即使显式给出本租户 ID）。
	other := s.d.CreateTenant(t, testutil.TenantSpec{})
	err = s.tx.InTx(t.Context(), other, func(ctx context.Context) error {
		_, err := s.repo.GetSession(ctx, s.tenant, full.ID, biz.LockNone)
		return err
	})
	require.ErrorIs(t, err, biz.ErrSessionNotFound)
	err = s.tx.InTx(t.Context(), other, func(ctx context.Context) error {
		list, err := s.repo.ListSessions(ctx, s.tenant, uuid.Nil, biz.SessionFilter{}, testNow, biz.OrgScope{All: true},
			listing.Page{})
		if err == nil && len(list) > 0 {
			return assert.AnError
		}
		return err
	})
	require.NoError(t, err)
	// 全部方法必须在事务内调用。
	outside := t.Context()
	for name, call := range map[string]func() error{
		"GetSession": func() error { _, err := s.repo.GetSession(outside, s.tenant, full.ID, biz.LockNone); return err },
		"InsertSession": func() error {
			return s.repo.InsertSession(outside, s.live(user, testNow))
		},
		"ActiveSessionIDs": func() error {
			_, err := s.repo.ActiveSessionIDs(outside, s.tenant, user, testNow)
			return err
		},
		"RotateSession": func() error {
			return s.repo.RotateSession(outside, s.tenant, full.ID, 2, testNow, testNow, testNow)
		},
		"ListUserSessions": func() error {
			_, err := s.repo.ListUserSessions(outside, s.tenant, user, testNow, 1)
			return err
		},
		"CountSessions": func() error {
			_, err := s.repo.CountSessions(outside, s.tenant, uuid.Nil, biz.SessionFilter{}, testNow, biz.OrgScope{All: true})
			return err
		},
		"MarkExpired": func() error { _, err := s.cleanup.MarkExpired(outside, s.tenant, testNow, 1); return err },
	} {
		require.Error(t, call(), name)
	}
}

// GetSession(LockUpdate) 与并发 UPDATE 互斥：等待方在持有方提交后才执行。
func TestSessionRepoLockUpdate(t *testing.T) {
	s := newSessionEnv(t)
	x := s.live(idgen.New(), testNow.Add(-time.Minute))
	s.insertSessions(t, x)
	ctx := t.Context()

	held := make(chan struct{})
	release, open := holdGate(t)
	holder := goTx(ctx, s.userEnv, func(ctx context.Context) error {
		defer close(held)
		if _, err := s.repo.GetSession(ctx, s.tenant, x.ID, biz.LockUpdate); err != nil {
			return err
		}
		held <- struct{}{}
		<-release
		return nil
	})
	<-held
	updated := make(chan struct{})
	waiter := goTx(ctx, s.userEnv, func(ctx context.Context) error {
		err := s.repo.RotateSession(ctx, s.tenant, x.ID, 2, testNow, testNow.Add(time.Hour), x.AbsoluteExpireAt)
		close(updated)
		return err
	})
	waitForLockWaiter(t, s.userEnv)
	select {
	case <-updated:
		t.Fatal("UPDATE 不应在行锁释放前完成")
	default:
	}
	open()
	require.NoError(t, <-holder)
	require.NoError(t, <-waiter)
	got, err := s.getSession(t, x.ID)
	require.NoError(t, err)
	assert.Equal(t, int64(2), got.RefreshGeneration)
}

func TestSessionRepoActiveAndRotate(t *testing.T) {
	s := newSessionEnv(t)
	user, other := idgen.New(), idgen.New()
	a := s.live(user, testNow.Add(-3*time.Hour))
	b := s.live(user, testNow.Add(-2*time.Hour))
	tie := s.live(user, testNow.Add(-2*time.Hour)) // 与 b 同一创建时间，按 id 排序
	if bytes.Compare(tie.ID[:], b.ID[:]) < 0 {
		b, tie = tie, b
	}
	idle := s.newSession(user, testNow.Add(-time.Hour), testNow, testNow.Add(time.Hour))                       // 空闲过期（等于 now 即过期）
	absolute := s.newSession(user, testNow.Add(-time.Hour), testNow.Add(time.Hour), testNow.Add(-time.Second)) // 绝对过期
	revoked := s.live(user, testNow.Add(-time.Hour))
	revoked.State = biz.SessionRevoked
	expired := s.live(user, testNow.Add(-time.Hour))
	expired.State = biz.SessionExpired
	foreign := s.live(other, testNow.Add(-time.Hour))
	s.insertSessions(t, a, b, tie, idle, absolute, revoked, expired, foreign)

	var ids []uuid.UUID
	require.NoError(t, s.run(t.Context(), func(ctx context.Context) error {
		var err error
		ids, err = s.repo.ActiveSessionIDs(ctx, s.tenant, user, testNow)
		return err
	}))
	assert.Equal(t, []uuid.UUID{a.ID, b.ID, tie.ID}, ids, "未过期的 active，按 created_at, id 升序")

	var list []*biz.Session
	require.NoError(t, s.run(t.Context(), func(ctx context.Context) error {
		var err error
		list, err = s.repo.ListUserSessions(ctx, s.tenant, user, testNow, 2)
		return err
	}))
	assert.Equal(t, []uuid.UUID{tie.ID, b.ID}, sessionIDs(list), "created_at、id 降序，至多 limit 个")

	// 轮换：写入代数与过期时间、updated_by 取 context 主体，不递增 revision。
	actor := idgen.New()
	newIdle, newAbs := testNow.Add(30*time.Minute), testNow.Add(4*time.Hour)
	require.NoError(t, s.run(asUser(t.Context(), actor), func(ctx context.Context) error {
		return s.repo.RotateSession(ctx, s.tenant, a.ID, 2, testNow, newIdle, newAbs)
	}))
	got, err := s.getSession(t, a.ID)
	require.NoError(t, err)
	assert.Equal(t, int64(2), got.RefreshGeneration)
	assert.True(t, got.RefreshedAt.Equal(testNow))
	assert.True(t, got.IdleExpireAt.Equal(newIdle))
	assert.True(t, got.AbsoluteExpireAt.Equal(newAbs))
	assert.Equal(t, int64(1), got.Revision, "轮换不递增 revision")
	assert.Equal(t, "user:"+actor.String(), got.UpdatedBy)
	assert.True(t, got.UpdatedAt.Equal(testNow))

	for _, id := range []uuid.UUID{revoked.ID, expired.ID, idgen.New()} {
		err := s.run(t.Context(), func(ctx context.Context) error {
			return s.repo.RotateSession(ctx, s.tenant, id, 2, testNow, newIdle, newAbs)
		})
		require.ErrorIs(t, err, biz.ErrSessionNotFound)
		assert.Equal(t, id.String(), errorx.From(err).Metadata()["session_id"])
	}
}

// sessionListFixture 是列表与可见性用例的数据：部门 root ⊃ child、other；用户 ua（root）、ub（child）、uc（other）、
// ud（无部门，created_by user:creator）、ue（root，已删除）。
type sessionListFixture struct {
	root, child, other              uuid.UUID
	ua, ub, uc, ud, ue              *biz.User
	uaLive, uaRevoked, ubLive       *biz.Session
	ucLive, ucExpired, udLateActive *biz.Session
	ueLive                          *biz.Session
}

func newSessionListFixture(t *testing.T, s *sessionEnv) *sessionListFixture {
	t.Helper()
	f := &sessionListFixture{}
	var rootPath string
	f.root, rootPath = s.department(t, uuid.Nil, "")
	f.child, _ = s.department(t, f.root, rootPath)
	f.other, _ = s.department(t, uuid.Nil, "")
	f.ua, f.ub, f.uc = s.newUser("ua", f.root, "system:iam"), s.newUser("ub", f.child, "system:iam"),
		s.newUser("uc", f.other, "system:iam")
	f.ud, f.ue = s.newUser("ud", uuid.Nil, "user:creator"), s.newUser("ue", f.root, "system:iam")
	s.insert(t, f.ua, f.ub, f.uc, f.ud, f.ue)
	s.exec(t, "UPDATE iam_user SET deleted_at = ? WHERE id = ?", testNow, f.ue.ID)

	f.uaLive = s.live(f.ua.ID, testNow.Add(-5*time.Hour))
	f.uaRevoked = s.live(f.ua.ID, testNow.Add(-6*time.Hour))
	f.uaRevoked.State = biz.SessionRevoked
	f.ubLive = s.live(f.ub.ID, testNow.Add(-4*time.Hour))
	f.ucLive = s.live(f.uc.ID, testNow.Add(-3*time.Hour))
	f.ucExpired = s.live(f.uc.ID, testNow.Add(-7*time.Hour))
	f.ucExpired.State = biz.SessionExpired
	f.udLateActive = s.newSession(f.ud.ID, testNow.Add(-2*time.Hour), testNow.Add(-time.Minute), testNow.Add(time.Hour))
	f.ueLive = s.live(f.ue.ID, testNow.Add(-time.Hour))
	s.insertSessions(t, f.uaLive, f.uaRevoked, f.ubLive, f.ucLive, f.ucExpired, f.udLateActive, f.ueLive)
	return f
}

func TestSessionRepoListAndCount(t *testing.T) {
	s := newSessionEnv(t)
	f := newSessionListFixture(t, s)
	all := biz.OrgScope{All: true}
	list := func(userID uuid.UUID, state biz.SessionState, scope biz.OrgScope, page listing.Page) ([]uuid.UUID, int64) {
		t.Helper()
		var out []*biz.Session
		var n int64
		require.NoError(t, s.run(t.Context(), func(ctx context.Context) error {
			var err error
			if out, err = s.repo.ListSessions(ctx, s.tenant, userID, biz.SessionFilter{State: state}, testNow, scope,
				page); err != nil {
				return err
			}
			n, err = s.repo.CountSessions(ctx, s.tenant, userID, biz.SessionFilter{State: state}, testNow, scope)
			return err
		}))
		return sessionIDs(out), n
	}

	cases := []struct {
		name   string
		user   uuid.UUID
		state  biz.SessionState
		scope  biz.OrgScope
		want   []*biz.Session
		reason string
	}{
		{"默认 ACTIVE", uuid.Nil, "", all, []*biz.Session{f.ucLive, f.ubLive, f.uaLive}, "已删除用户的会话不可见、已过期不算 ACTIVE"},
		{"ACTIVE", uuid.Nil, biz.SessionActive, all, []*biz.Session{f.ucLive, f.ubLive, f.uaLive}, ""},
		{"EXPIRED", uuid.Nil, biz.SessionExpired, all, []*biz.Session{f.udLateActive, f.ucExpired}, "含 active 但已过期"},
		{"REVOKED", uuid.Nil, biz.SessionRevoked, all, []*biz.Session{f.uaRevoked}, ""},
		{"指定用户", f.ua.ID, "", all, []*biz.Session{f.uaLive}, ""},
		{"指定已删除用户", f.ue.ID, "", all, nil, "已删除用户不可见"},
		{"Departments", uuid.Nil, "", biz.OrgScope{Departments: []uuid.UUID{f.root}}, []*biz.Session{f.uaLive}, "精确部门不含下级"},
		{"SubtreeRoots", uuid.Nil, "", biz.OrgScope{SubtreeRoots: []uuid.UUID{f.root}}, []*biz.Session{f.ubLive, f.uaLive}, "含下级"},
		{"CreatedBy", uuid.Nil, biz.SessionExpired, biz.OrgScope{CreatedBy: "user:creator"}, []*biz.Session{f.udLateActive}, ""},
		{
			"组合 OR", uuid.Nil, "",
			biz.OrgScope{Departments: []uuid.UUID{f.other}, SubtreeRoots: []uuid.UUID{f.child}},
			[]*biz.Session{f.ucLive, f.ubLive},
			"",
		},
		{"MatchesNothing", uuid.Nil, "", biz.OrgScope{}, nil, ""},
		{"范围外的指定用户", f.uc.ID, "", biz.OrgScope{Departments: []uuid.UUID{f.root}}, nil, ""},
	}
	owner := map[uuid.UUID]uuid.UUID{}
	for _, x := range []*biz.Session{f.uaLive, f.uaRevoked, f.ubLive, f.ucLive, f.ucExpired, f.udLateActive, f.ueLive} {
		owner[x.ID] = x.UserID
	}
	for _, c := range cases {
		ids, n := list(c.user, c.state, c.scope, listing.Page{})
		assert.Equal(t, sessionIDs(c.want), ids, "%s：%s", c.name, c.reason)
		assert.Equal(t, int64(len(c.want)), n, "%s：总数", c.name)
		// 对照：会话的可见性与用户列表（UserRepo.scopedUsers，同一语义）一致。
		var users []*biz.User
		require.NoError(t, s.run(t.Context(), func(ctx context.Context) error {
			var err error
			users, err = s.userEnv.repo.ListUsers(ctx, s.tenant, listing.Query{}, c.scope)
			return err
		}))
		visible := userIDs(users)
		for _, id := range ids {
			assert.Contains(t, visible, owner[id], "%s：会话的用户在可见用户中", c.name)
		}
	}

	ids, n := list(uuid.Nil, biz.SessionActive, all, listing.Page{Offset: 1, Limit: 1})
	assert.Equal(t, []uuid.UUID{f.ubLive.ID}, ids, "分页：created_at 降序")
	assert.Equal(t, int64(3), n, "总数不受分页影响")

	err := s.run(t.Context(), func(ctx context.Context) error {
		_, err := s.repo.ListSessions(ctx, s.tenant, uuid.Nil, biz.SessionFilter{State: "bogus"}, testNow, all, listing.Page{})
		return err
	})
	require.ErrorContains(t, err, "bogus")
}

func TestSessionCleanupRepo(t *testing.T) {
	s := newSessionEnv(t)
	ctx := biz.SystemContext(t.Context(), "iam")
	user := idgen.New()
	before := testNow.Add(-time.Hour)

	// 步骤 1：停用前建立的 active 会话分批吊销。
	old := make([]*biz.Session, 0, 10)
	for i := range 7 {
		old = append(old, s.live(user, before.Add(-time.Duration(i+1)*time.Minute)))
	}
	boundary := s.live(user, before) // created_at = before 不早于 before，保留
	newer := s.live(user, before.Add(time.Minute))
	alreadyRevoked := s.live(user, before.Add(-time.Hour))
	alreadyRevoked.State = biz.SessionRevoked
	s.insertSessions(t, append(old, boundary, newer, alreadyRevoked)...)

	revoke := func() int {
		t.Helper()
		var n int
		require.NoError(t, s.run(ctx, func(ctx context.Context) error {
			var err error
			n, err = s.cleanup.RevokeCreatedBefore(ctx, s.tenant, before, testNow, 5)
			return err
		}))
		return n
	}
	assert.Equal(t, 5, revoke(), "批量上限")
	assert.Equal(t, 2, revoke())
	assert.Equal(t, 0, revoke())
	for _, x := range old {
		got, err := s.getSession(t, x.ID)
		require.NoError(t, err)
		assert.Equal(t, biz.SessionRevoked, got.State)
		assert.Equal(t, biz.SessionRevokeTenantDisabled, got.RevokeReason)
		require.NotNil(t, got.RevokedAt)
		assert.True(t, got.RevokedAt.Equal(testNow))
		assert.Equal(t, int64(2), got.Revision)
		assert.Equal(t, "system:iam", got.UpdatedBy)
	}
	for _, x := range []*biz.Session{boundary, newer} {
		got, err := s.getSession(t, x.ID)
		require.NoError(t, err)
		assert.Equal(t, biz.SessionActive, got.State, "不早于 before 的会话保留")
	}
	got, err := s.getSession(t, alreadyRevoked.ID)
	require.NoError(t, err)
	assert.Equal(t, int64(1), got.Revision, "已吊销的不再修改")

	// 步骤 2：过期的 active 会话分批落库为 expired。
	idle := s.newSession(user, testNow.Add(-2*time.Hour), testNow, testNow.Add(time.Hour))
	absolute := s.newSession(user, testNow.Add(-2*time.Hour), testNow.Add(time.Hour), testNow.Add(-time.Second))
	// 两个过期时间都已到，但不早于步骤 3 的 endedBefore，不被删除。
	both := s.newSession(user, testNow.Add(-3*time.Hour), testNow.Add(-10*time.Minute), testNow.Add(-5*time.Minute))
	s.insertSessions(t, idle, absolute, both)
	markExpired := func() int {
		t.Helper()
		var n int
		require.NoError(t, s.run(ctx, func(ctx context.Context) error {
			var err error
			n, err = s.cleanup.MarkExpired(ctx, s.tenant, testNow, 2)
			return err
		}))
		return n
	}
	assert.Equal(t, 2, markExpired(), "批量上限")
	assert.Equal(t, 1, markExpired())
	assert.Equal(t, 0, markExpired(), "未过期的 boundary、newer 不受影响")
	for _, x := range []*biz.Session{idle, absolute, both} {
		got, err := s.getSession(t, x.ID)
		require.NoError(t, err)
		assert.Equal(t, biz.SessionExpired, got.State)
		assert.Equal(t, int64(2), got.Revision)
		assert.Equal(t, "system:iam", got.UpdatedBy)
		assert.Nil(t, got.RevokedAt)
	}

	// 步骤 3：结束时间早于 endedBefore 的非 active 会话删除。
	endedBefore := testNow.Add(-30 * time.Minute)
	revokedOld := s.live(user, testNow.Add(-3*time.Hour))
	revokedOld.State = biz.SessionRevoked
	oldAt := endedBefore.Add(-time.Second)
	revokedOld.RevokedAt = &oldAt
	revokedRecent := s.live(user, testNow.Add(-3*time.Hour))
	revokedRecent.State = biz.SessionRevoked
	recentAt := endedBefore
	revokedRecent.RevokedAt = &recentAt
	// revoked_at 晚于 endedBefore 而过期时间更早：以吊销时间为准，保留。
	revokedRecent.IdleExpireAt = endedBefore.Add(-time.Hour)
	expiredOld := s.newSession(user, testNow.Add(-5*time.Hour), endedBefore.Add(-time.Minute), testNow.Add(time.Hour))
	expiredOld.State = biz.SessionExpired
	expiredRecent := s.newSession(user, testNow.Add(-5*time.Hour), testNow.Add(time.Hour), endedBefore.Add(time.Minute))
	expiredRecent.State = biz.SessionExpired
	activeOld := s.newSession(user, testNow.Add(-5*time.Hour), endedBefore.Add(-time.Hour), endedBefore.Add(-time.Hour))
	s.insertSessions(t, revokedOld, revokedRecent, expiredOld, expiredRecent, activeOld)

	var deleted int
	require.NoError(t, s.run(ctx, func(ctx context.Context) error {
		var err error
		deleted, err = s.cleanup.DeleteEnded(ctx, s.tenant, endedBefore, 5000)
		return err
	}))
	// alreadyRevoked（revoked_at 为空，过期时间在未来）不删；revokedOld、expiredOld 删除。
	assert.Equal(t, 2, deleted)
	for _, x := range []*biz.Session{revokedOld, expiredOld} {
		_, err := s.getSession(t, x.ID)
		require.ErrorIs(t, err, biz.ErrSessionNotFound, "已删除")
	}
	for _, x := range []*biz.Session{revokedRecent, expiredRecent, activeOld, alreadyRevoked} {
		_, err := s.getSession(t, x.ID)
		require.NoError(t, err, "保留")
	}

	// 批量上限同样适用于删除。
	batch := make([]*biz.Session, 0, 3)
	for range 3 {
		x := s.newSession(user, testNow.Add(-5*time.Hour), endedBefore.Add(-time.Hour), endedBefore.Add(-time.Hour))
		x.State = biz.SessionExpired
		batch = append(batch, x)
	}
	s.insertSessions(t, batch...)
	require.NoError(t, s.run(ctx, func(ctx context.Context) error {
		var err error
		deleted, err = s.cleanup.DeleteEnded(ctx, s.tenant, endedBefore, 2)
		return err
	}))
	assert.Equal(t, 2, deleted)
}

// 清理语句以 FOR UPDATE SKIP LOCKED 选取：另一事务持有的行被跳过，不等待。
func TestSessionCleanupSkipLocked(t *testing.T) {
	s := newSessionEnv(t)
	user := idgen.New()
	locked := s.newSession(user, testNow.Add(-2*time.Hour), testNow.Add(-time.Minute), testNow.Add(time.Hour))
	free := s.newSession(user, testNow.Add(-2*time.Hour), testNow.Add(-time.Minute), testNow.Add(time.Hour))
	// 两条已结束一小时的会话：endedLocked 被持有，endedFree 可删除。
	endedLocked := s.newSession(user, testNow.Add(-3*time.Hour), testNow.Add(-time.Hour), testNow.Add(time.Hour))
	endedLocked.State = biz.SessionExpired
	endedFree := s.newSession(user, testNow.Add(-3*time.Hour), testNow.Add(-time.Hour), testNow.Add(time.Hour))
	endedFree.State = biz.SessionExpired
	s.insertSessions(t, locked, free, endedLocked, endedFree)
	ctx := t.Context()

	held := make(chan struct{})
	release, open := holdGate(t)
	holder := goTx(ctx, s.userEnv, func(ctx context.Context) error {
		defer close(held)
		for _, id := range []uuid.UUID{locked.ID, endedLocked.ID} {
			if _, err := s.repo.GetSession(ctx, s.tenant, id, biz.LockUpdate); err != nil {
				return err
			}
		}
		held <- struct{}{}
		<-release
		return nil
	})
	<-held
	sys := biz.SystemContext(ctx, "iam")
	run := func(op func(ctx context.Context) (int, error)) int {
		t.Helper()
		var n int
		require.NoError(t, s.run(sys, func(ctx context.Context) error {
			// 若语句等待行锁则在 2 秒后失败，而不是挂起到持有方释放。
			if err := s.d.App.Conn(ctx).Exec("SET LOCAL lock_timeout = '2s'").Error; err != nil {
				return err
			}
			var err error
			n, err = op(ctx)
			return err
		}))
		return n
	}
	assert.Equal(t, 1, run(func(ctx context.Context) (int, error) {
		return s.cleanup.MarkExpired(ctx, s.tenant, testNow, 10)
	}), "被持有的行被跳过")
	assert.Equal(t, 0, run(func(ctx context.Context) (int, error) {
		return s.cleanup.RevokeCreatedBefore(ctx, s.tenant, testNow, testNow, 10)
	}), "free 已是 expired；locked 被跳过")
	// endedBefore 早于 free 的过期时间，只有 endedLocked、endedFree 符合条件。
	assert.Equal(t, 1, run(func(ctx context.Context) (int, error) {
		return s.cleanup.DeleteEnded(ctx, s.tenant, testNow.Add(-30*time.Minute), 10)
	}), "endedLocked 被跳过，只删除 endedFree")
	open()
	require.NoError(t, <-holder)

	got, err := s.getSession(t, locked.ID)
	require.NoError(t, err)
	assert.Equal(t, biz.SessionActive, got.State, "持有期间未被修改")
	_, err = s.getSession(t, endedLocked.ID)
	require.NoError(t, err, "持有期间未被删除")
	_, err = s.getSession(t, endedFree.ID)
	require.ErrorIs(t, err, biz.ErrSessionNotFound)
	assert.Equal(t, 1, run(func(ctx context.Context) (int, error) {
		return s.cleanup.MarkExpired(ctx, s.tenant, testNow, 10)
	}), "释放后下一轮处理")
}
