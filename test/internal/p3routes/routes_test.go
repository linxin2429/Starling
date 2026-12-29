package p3routes_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	"github.com/linxin2429/Starling/test/internal/p3routes"
)

func TestP3RPCInventory(t *testing.T) {
	routes := p3routes.All()
	internal, public := map[string]int{}, map[string]int{}
	seen := map[string]string{}
	for _, r := range routes {
		opts := r.Method.Options()
		require.True(t, proto.HasExtension(opts, commonv1.E_Auth), r.RPC)
		auth := proto.GetExtension(opts, commonv1.E_Auth).(*commonv1.AuthRule)
		require.False(t, auth.GetAllowAnonymous(), r.RPC)
		require.Equal(t, r.Method.Parent().Name() == "InternalService", r.Internal, r.RPC)
		require.Equal(t, !r.Internal, proto.HasExtension(opts, annotations.E_Http), r.RPC)
		if r.Internal {
			internal[r.Domain]++
			require.Empty(t, r.Path, r.RPC)
			require.Empty(t, r.Verb, r.RPC)
			require.Equal(t, []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE}, auth.GetPrincipalTypes(), r.RPC)
			continue
		}
		public[r.Domain]++
		require.True(t, r.User || r.App, r.RPC)
		require.NotContains(t, auth.GetPrincipalTypes(), commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE, r.RPC)
		require.Regexp(t, `^/api/v1/[A-Za-z0-9_:/.-]+$`, r.Path, r.RPC)
		key := r.Verb + " " + r.Path
		require.NotContains(t, seen, key, r.RPC)
		seen[key] = r.RPC
		if r.Permission == "" {
			require.Equal(t, "notify", r.Domain, r.RPC)
			require.Contains(t, []string{"InboxService", "MyAnnouncementService", "PreferenceService"}, string(r.Method.Parent().Name()), r.RPC)
			require.False(t, r.App, r.RPC)
		} else {
			require.Regexp(t, "^"+r.Domain+`:[A-Za-z0-9]+:[A-Za-z0-9]+$`, r.Permission, r.RPC)
		}
	}
	// 数量是独立核对项，避免包未链接、服务删除或筛选错误时静默少测。
	require.Equal(t, map[string]int{"alarm": 46, "data": 12, "notify": 67, "rule": 89}, public)
	require.Equal(t, map[string]int{
		"alarm": 6, "command": 4, "data": 3, "device": 24, "iam": 11, "notify": 7,
		"product": 8, "rule": 12, "scheduler": 8, "script": 6,
	}, internal)
}

func TestHTTPTemplate(t *testing.T) {
	const key = "00000000-0000-7000-8000-000000000099"
	expected := map[string]string{
		"GetAlarm":             "GET /api/v1/alarms/" + key,
		"UpdateAlarmPolicy":    "PATCH /api/v1/alarmPolicies/" + key,
		"GetMyPreference":      "GET /api/v1/notificationPreferences:mine",
		"ListAttempts":         "GET /api/v1/notifications/" + key + "/deliveries/" + key + "/attempts",
		"PublishAlarmTemplate": "POST /api/v1/alarmTemplates/" + key + ":publish",
		"DeleteChannel":        "DELETE /api/v1/notificationChannels/" + key,
	}
	for _, r := range p3routes.All() {
		method := string(r.Method.Name())
		if want, ok := expected[method]; ok {
			require.Equal(t, want, r.Verb+" "+r.Path)
			delete(expected, method)
		}
	}
	require.Empty(t, expected)
}
