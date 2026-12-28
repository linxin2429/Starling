package biz

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/principal"
)

func TestAlarmAndInboxPermissions(t *testing.T) {
	id := identity()
	id.Principal.Roles = nil
	for _, tc := range []struct {
		name           string
		scope          principal.DataScope
		read, security bool
		want           Kind
	}{
		{"无角色仍收本人提示", principal.ScopeUnspecified, false, false, Inbox},
		{"仅安全权限不足", principal.ScopeAll, false, true, Inbox},
		{"仅告警权限可看授权设备", principal.ScopeAll, true, false, Inbox | Alarm},
		{"有限范围不可看平台", principal.ScopeOrg, true, true, Inbox | Alarm},
		{"全租户且两项读权齐备", principal.ScopeAll, true, true, Inbox | Alarm | PlatformAlarm},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id.Principal.DataScope = tc.scope
			g := authorized(id, map[string]bool{alarmCode: tc.read, securityCode: tc.security})
			require.Equal(t, tc.want, g.types)
		})
	}
	id.Principal.HomeTenantID = newID().String()
	id.Principal.PlatformAdmin = true
	require.Zero(t, authorized(id, nil))
	id.Principal.HomeTenantID = ""
	id.Principal.Type = principal.TypeApp
	require.Zero(t, authorized(id, nil))
	id.Principal.Type = principal.TypeUser
	id.Principal.TenantID = newID().String()
	require.Zero(t, authorized(id, nil))
	id.Principal.TenantID = id.TenantID.String()
	id.Principal.ID = newID().String()
	require.Zero(t, authorized(id, nil))
}

func TestTaskObjectAuthorization(t *testing.T) {
	require.Empty(t, TaskKind(0).Collection())
	for _, tc := range []struct {
		kind                                 TaskKind
		collection, code, service, operation string
		direct                               bool
	}{
		{RulePublish, "rulePublishTasks", "rule:publishTask:read", "rule", "publish", true},
		{RuleRecompute, "ruleRecomputeTasks", "rule:recomputeTask:read", "rule", "recompute", true},
		{DataExport, "dataExportTasks", "data:dataExportTask:read", "data", "export", false},
		{AlarmExport, "alarmExportTasks", "alarm:alarmExportTask:read", "alarm", "export", false},
	} {
		t.Run(tc.collection, func(t *testing.T) {
			require.Equal(t, tc.kind, LookupTask(tc.service, tc.operation))
			require.Equal(t, tc.collection, tc.kind.Collection())
			require.Equal(t, tc.direct, tc.kind.OwnerOnly())
			id := identity()
			self := "user:" + id.Principal.ID
			other := "user:" + newID().String()
			require.False(t, authorized(id, nil).mayRead(tc.kind, self))
			for _, scope := range []principal.DataScope{principal.ScopeAll, principal.ScopeSelf} {
				id.Principal.DataScope = scope
				for _, admin := range []bool{false, true} {
					id.Principal.PlatformAdmin = admin
					g := authorized(id, map[string]bool{tc.code: true})
					require.True(t, g.mayRead(tc.kind, self))
					want := !tc.direct && (admin || scope == principal.ScopeAll)
					require.Equal(t, want, g.mayRead(tc.kind, other))
					require.Equal(t, want, g.mayRead(tc.kind, "app:"+id.Principal.ID))
					require.False(t, g.mayRead(0, self))
				}
			}
		})
	}
}

func inbox(s *Session, recipient uuid.UUID, value string) {
	s.tenant.Load().dispatch(&Update{
		Kind: Inbox, Recipient: recipient, Received: s.now(), Changed: s.now().Add(-3 * time.Second),
		Encode: func() (Frame, error) { return Frame{Event: "inbox", Data: []byte(value)}, nil },
	})
}

func TestInboxUsesOnlyTenantAndLoggedInUser(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		f.m.id.Principal.Roles = nil
		admin := identity()
		admin.TenantID = f.m.id.TenantID
		admin.Principal.TenantID = admin.TenantID.String()
		admin.Principal.PlatformAdmin = true
		f.m.tokens["admin"] = admin
		other := identity()
		other.UserID = f.m.id.UserID
		other.Principal.ID = other.UserID.String()
		f.m.tokens["other"] = other
		f.m.setAllowed(func(context.Context, *principal.Principal) (map[string]bool, error) { return nil, nil })
		a, b := f.active(t, "ok"), f.active(t, "ok")
		adminSession, otherSession := f.active(t, "admin"), f.active(t, "other")
		for _, s := range []*Session{a, b, adminSession, otherSession} {
			require.Equal(t, Inbox, f.sub(t, s, "one", Inbox).Active)
		}
		f.sub(t, a, "overlap", Inbox)
		inbox(a, f.m.id.UserID, "mine")
		inbox(a, admin.UserID, "admin")
		inbox(a, newID(), "stranger")
		require.Zero(t, f.m.resolves.Load())
		first := take(a).msg
		require.NotNil(t, first)
		require.Equal(t, "mine", string(first.Data))
		require.Same(t, first, take(b).msg)
		require.Equal(t, "admin", string(take(adminSession).msg.Data))
		for _, s := range []*Session{a, b, adminSession, otherSession} {
			require.Nil(t, take(s).msg)
		}
	})
}

func TestPlatformAndDeviceAlarmIndexes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.active(t, "ok")
		d, hidden := newID(), newID()
		f.m.setResolve(func(context.Context, ScopeSnapshot, []uuid.UUID) ([]uuid.UUID, error) {
			return []uuid.UUID{d}, nil
		})
		status := f.sub(t, s, "mixed", Alarm|PlatformAlarm, d, hidden)
		require.ElementsMatch(t, []uuid.UUID{hidden}, status.Unavailable)
		f.sub(t, s, "overlap", Alarm|PlatformAlarm, d)
		dispatch(s, Alarm, hidden, "invisible")
		dispatch(s, Alarm, d, "visible")
		dispatch(s, PlatformAlarm, uuid.Nil(), "platform")
		require.Equal(t, "visible", string(take(s).msg.Data))
		require.Equal(t, "platform", string(take(s).msg.Data))
		require.Nil(t, take(s).msg)
		s.Unsubscribe("one", "mixed")
		require.Equal(t, "one", f.control(t, s).RequestID)
		s.Unsubscribe("two", "overlap")
		require.Equal(t, "two", f.control(t, s).RequestID)
		dispatch(s, Alarm, d, "unsubscribed")
		dispatch(s, PlatformAlarm, uuid.Nil(), "unsubscribed")
		require.Nil(t, take(s).msg)
		require.Empty(t, s.tenant.Load().platform)
	})
}

func TestHintGenerationNeverRevivesAfterPrivilegeChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.active(t, "ok")
		d := newID()
		f.sub(t, s, "watch", Inbox|Alarm|PlatformAlarm|Task|Property, d)
		send := func() {
			inbox(s, f.m.id.UserID, "inbox")
			dispatch(s, Alarm, d, "visible")
			dispatch(s, PlatformAlarm, uuid.Nil(), "platform")
			task(s, RulePublish, "user:"+f.m.id.UserID.String())
			task(s, DataExport, "user:"+f.m.id.UserID.String())
		}
		send()
		dispatch(s, Property, d, "legacy")
		gate := make(chan struct{})
		f.m.setAllowed(func(context.Context, *principal.Principal) (map[string]bool, error) {
			<-gate
			permissions := map[string]bool{}
			for _, c := range PermissionCodes() {
				permissions[c] = true
			}
			return permissions, nil
		})
		f.h.PermissionChanged(f.m.id.TenantID, 2, 0)
		tick(0)
		require.Equal(t, suspendedState, stateOf(s))
		send()
		require.Nil(t, take(s).msg)
		close(gate)
		tick(0)
		require.Equal(t, activeState, stateOf(s))
		require.Equal(t, int64(10), f.m.hintDrops.Load())
		require.Equal(t, "legacy", string(take(s).msg.Data))
		require.Nil(t, take(s).msg)
		send()
		require.Equal(t, 5, s.updates.count)
	})
}

func TestWriteRevalidatesRecipientAndCreator(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		s := f.active(t, "ok")
		f.sub(t, s, "watch", Inbox|Task)
		s.mu.Lock()
		s.enqueue(&s.updates, &message{kind: Inbox, recipient: newID()}, 0)
		s.enqueue(&s.updates, &message{kind: Task, task: RulePublish, creator: "user:" + newID().String()}, 0)
		s.mu.Unlock()
		inbox(s, f.m.id.UserID, "valid")
		v := take(s)
		require.Equal(t, "valid", string(v.msg.Data))
		require.Equal(t, int64(2), f.m.hintDrops.Load())
	})
}

func TestHintAgeAndOverflow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t, func(o *Options) { o.Queue.Frames = 1 })
		s := f.active(t, "ok")
		f.sub(t, s, "watch", Inbox)
		inbox(s, f.m.id.UserID, "old")
		inbox(s, f.m.id.UserID, "new")
		tick(time.Second)
		w := &transport{}
		var group errgroup.Group
		group.Go(func() error { s.WriteLoop(t.Context(), w); return nil })
		tick(0)
		s.Disconnected()
		require.NoError(t, group.Wait())
		require.Equal(t, int64(1), f.m.hintDrops.Load())
		require.Equal(t, int64(4*time.Second), f.m.lastAge.Load())
		require.Len(t, w.frames, 2)
		require.Equal(t, "new", string(w.frames[0].Data))
		require.Equal(t, "dataLoss", w.frames[1].Event)
	})
}

// 撤权广播晚于换令牌时，旧令牌的 sid、pv 及签名仍有效，但不能恢复旧 ALL 权限。
func TestHintRenewalCannotRollBackAdoptedUserVersion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t)
		newer := f.m.id.renewed()
		newer.UserVersion = 2
		newer.Principal.DataScope = principal.ScopeSelf
		newer.Principal.Roles = []string{"personal"}
		f.m.tokens["newer"] = newer
		first := f.active(t, "newer")
		renewed := f.active(t, "ok")
		submit(t, renewed, "newer")
		require.Equal(t, activeState, f.control(t, renewed).Session.State)
		for _, s := range []*Session{first, renewed} {
			require.Equal(t, PlatformAlarm, f.sub(t, s, "watch", PlatformAlarm|Inbox).Denied)
			submit(t, s, "ok")
			require.ErrorIs(t, f.control(t, s).Err, ErrRefresh)
			require.Equal(t, activeState, stateOf(s))
			require.Equal(t, newer, s.idn)
			require.Equal(t, newer.scope(), s.scope)
			require.Zero(t, s.access.types&PlatformAlarm)
			dispatch(s, PlatformAlarm, uuid.Nil(), "denied")
			require.Nil(t, take(s).msg)
		}
	})
}

func TestFailedReplacementReleasesOnlyScopePause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := start(t, func(o *Options) { o.Capacity.DevicesPerConnection = 1 })
		f.m.id.Principal.DataScope = principal.ScopeOrgAndBelow
		s := f.active(t, "ok")
		f.sub(t, s, "personal", Inbox)
		gate := make(chan struct{})
		f.m.setResolve(func(ctx context.Context, _ ScopeSnapshot, ids []uuid.UUID) ([]uuid.UUID, error) {
			select {
			case <-gate:
				return ids, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
		sub := Subscription{ID: "alarms", Types: Alarm, Devices: []uuid.UUID{newID()}}
		s.Subscribe("pending", sub)
		tick(0)
		f.h.PermissionChanged(f.m.id.TenantID, 1, 1)
		tick(0)
		require.Equal(t, suspendedState, stateOf(s))
		s.mu.Lock()
		s.pauseLocked(permissionCheck, true)
		s.mu.Unlock()
		sub.Devices = append(sub.Devices, newID())
		s.Subscribe("over", sub)
		close(gate)
		tick(0)
		require.Empty(t, s.pending)
		require.Empty(t, s.known)
		require.Equal(t, permissionCheck, s.paused)
		require.ErrorIs(t, f.control(t, s).Err, errConflict)
		require.Error(t, f.control(t, s).Err)
		s.mu.Lock()
		s.pauseLocked(permissionCheck, false)
		s.mu.Unlock()
		require.Equal(t, activeState, stateOf(s))
		inbox(s, f.m.id.UserID, "restored")
		require.Equal(t, "restored", string(take(s).msg.Data))
	})
}
