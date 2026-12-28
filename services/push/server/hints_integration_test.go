//go:build integration

package server

import (
	"bufio"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

func (i *environment) hint(t *testing.T, tenant, service, kind, typ string, p proto.Message, at time.Time) {
	t.Helper()
	tid, err := idgen.Parse(tenant)
	require.NoError(t, err)
	ev := mq.Event{Subject: mq.RealtimeSubject(tid, kind), Type: typ, Time: at, Tenant: tid, Payload: p}
	msg, err := mq.NewBuilder(service, clock.Real(), idgen.V7{}).Build(t.Context(), &ev)
	require.NoError(t, err)
	require.NoError(t, i.pub.PublishMsg(msg))
	require.NoError(t, i.pub.FlushTimeout(time.Second))
}

func (i *environment) taskHint(t *testing.T, c authn.UserClaims, service, kind string) string {
	t.Helper()
	at := clock.Real().Now()
	name := biz.LookupTask(service, kind).Collection() + "/" + idgen.NewString()
	u := &eventv1.TaskUpdate{
		TenantId: c.TenantID, Name: name, Service: service, Kind: kind,
		State: eventv1.TaskUpdate_STATE_SUCCEEDED, ProgressPercent: 100, CreatedBy: "user:" + c.Subject,
		UpdateTime: timestamppb.New(at),
	}
	i.hint(t, c.TenantID, service, "task", mq.TaskUpdatedType(service, kind), u, at)
	return name
}

func (i *environment) inboxHint(t *testing.T, c authn.UserClaims) string {
	t.Helper()
	at := clock.Real().Now()
	u := &eventv1.InboxUpdate{
		TenantId: c.TenantID, UserId: c.Subject, InboxId: idgen.NewString(), Revision: 1,
		Change: eventv1.InboxUpdate_CHANGE_CREATED, UpdateTime: timestamppb.New(at),
	}
	i.hint(t, c.TenantID, "notify", "inbox", mq.CETypeInboxUpdated, u, at)
	return "inboxMessages/" + u.GetInboxId()
}

func (i *environment) alarmHint(t *testing.T, tenant string, platform bool) string {
	t.Helper()
	at := clock.Real().Now()
	u := &eventv1.AlarmUpdate{
		TenantId: tenant, AlarmId: idgen.NewString(), Revision: 12, Platform: platform,
		Change: eventv1.AlarmUpdate_CHANGE_COUNT, UpdateTime: timestamppb.New(at),
	}
	if !platform {
		u.DeviceId = i.target
	}
	i.hint(t, tenant, "alarm", "alarm", mq.CETypeAlarmUpdated, u, at)
	return "alarms/" + u.GetAlarmId()
}

func sseFrame(t *testing.T, r *bufio.Reader, event string) *pushv1.ServerFrame {
	t.Helper()
	nextLine := func() string {
		line, err := r.ReadString('\n')
		require.NoError(t, err)
		return strings.TrimSuffix(line, "\n")
	}
	require.Equal(t, "event: "+event, nextLine())
	raw, ok := strings.CutPrefix(nextLine(), "data: ")
	require.True(t, ok)
	f := &pushv1.ServerFrame{}
	require.NoError(t, protojson.Unmarshal([]byte(raw), f))
	require.Empty(t, nextLine())
	return f
}

// 在同一租户内按确定顺序发布各类更新。后一个应当收到的合法帧同时验证前面没有串收，
// 不依靠短超时判断“不应该收到”的负例。
func (i *environment) checkHints(t *testing.T) {
	alice, admin, reader := newClaims(), newClaims(), newClaims()
	admin.TenantID, reader.TenantID = alice.TenantID, alice.TenantID
	admin.PlatformAdmin, admin.DataScope = true, principal.ScopeAll
	admin.OrgIDs = nil
	reader.Roles, reader.OrgIDs, reader.DataScope = nil, nil, principal.ScopeUnspecified
	a := i.replicas[0].dial(t, i.issue(t, alice, 0))
	b := i.replicas[1].dial(t, i.issue(t, admin, 0))
	require.Equal(t, pushv1.SessionStatus_STATE_ACTIVE, frame(t, a).GetSession().GetState())
	require.Equal(t, pushv1.SessionStatus_STATE_ACTIVE, frame(t, b).GetSession().GetState())
	raw := `{"id":"a","subscribe":{"subscriptionId":"alerts","types":[4,5,6,7],"devices":["devices/` + i.target + `"]}}`
	require.NoError(t, a.Write(t.Context(), websocket.MessageText, []byte(raw)))
	raw = `{"id":"b","subscribe":{"subscriptionId":"admin","types":[4,6,7]}}`
	require.NoError(t, b.Write(t.Context(), websocket.MessageText, []byte(raw)))
	require.Equal(t, []pushv1.UpdateType{pushv1.UpdateType_UPDATE_TYPE_PLATFORM_ALARM}, frame(t, a).GetSubscription().GetDeniedTypes())
	require.Len(t, frame(t, b).GetSubscription().GetActiveTypes(), 3)
	c := i.replicas[1].sseFor(t, i.issue(t, reader, 0), `{"subscriptions":[{"subscriptionId":"c","types":[4,6,7]}]}`)
	require.Equal(t, pushv1.SessionStatus_STATE_ACTIVE, sseFrame(t, c, "session").GetSession().GetState())
	require.Equal(t, []pushv1.UpdateType{pushv1.UpdateType_UPDATE_TYPE_INBOX},
		sseFrame(t, c, "subscription").GetSubscription().GetActiveTypes())
	own := i.inboxHint(t, alice)
	device := i.alarmHint(t, alice.TenantID, false)
	platform := i.alarmHint(t, alice.TenantID, true)
	require.Equal(t, own, frame(t, a).GetInbox().GetInboxMessage())
	require.Equal(t, device, frame(t, a).GetAlarm().GetAlarm())
	require.Equal(t, platform, frame(t, b).GetAlarm().GetAlarm())
	for _, kind := range []string{"publish", "recompute"} {
		task := i.taskHint(t, alice, "rule", kind)
		require.Equal(t, task, frame(t, a).GetTask().GetTask())
	}
	for _, svc := range []string{"data", "alarm"} {
		task := i.taskHint(t, alice, svc, "export")
		require.Equal(t, task, frame(t, a).GetTask().GetTask())
		require.Equal(t, task, frame(t, b).GetTask().GetTask())
	}
	forReader := i.inboxHint(t, reader)
	forAdmin := i.inboxHint(t, admin)
	forAlice := i.inboxHint(t, alice)
	require.Equal(t, forAdmin, frame(t, b).GetInbox().GetInboxMessage())
	require.Equal(t, forAlice, frame(t, a).GetInbox().GetInboxMessage())
	require.Equal(t, forReader, sseFrame(t, c, "inbox").GetInbox().GetInboxMessage())
	// 站内信只向角色为空的登录用户本人分发，已有全量管理员订阅也不可见。
	i.revoke(t, reader, 0)
	require.Equal(t, "SESSION_REVOKED", sseFrame(t, c, "error").GetError().GetReason())
}
