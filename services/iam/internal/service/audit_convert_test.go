package service

import (
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/common/v1"
	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

func TestParseLogName(t *testing.T) {
	t.Parallel()
	id := idgen.New()
	got, err := parseLogName("auditLogs/"+id.String(), auditLogNamePrefix, biz.ErrAuditLogNotFound)
	require.NoError(t, err)
	assert.Equal(t, id, got)
	for _, bad := range []string{"", "auditLogs/", "auditLogs/x", "loginLogs/" + id.String(), id.String()} {
		_, err := parseLogName(bad, auditLogNamePrefix, biz.ErrAuditLogNotFound)
		assert.ErrorIs(t, err, biz.ErrAuditLogNotFound, bad)
	}
}

func TestAuditLogToProto(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 11, 3, 4, 5, 6, 0, time.UTC)
	id := idgen.NewV7At(at)
	r := &biz.AuditRecord{
		ID: id, CreatedAt: at, TenantID: logSvcTenant, ReceivedAt: at.Add(time.Second), Source: "iam",
		ActorType: biz.AuditActorUser, ActorID: logSvcUser.String(), ActorDisplayName: "Alice",
		ActorTenantID: logSvcTenant, SessionID: "s-1", Method: "/iot.iam.v1.UserService/DeleteUser",
		Permission: "iam:user:delete", Action: "deleted", ResourceType: "iam.iot/User", ResourceName: "users/1",
		OldValue: []byte(`{"display_name":"A","n":1}`), ChangedFields: []string{"display_name"}, Truncated: true,
		Result: biz.LogResultSucceeded, ErrorReason: "", RequestID: "req", TraceID: "trace",
		ClientIP: netip.MustParseAddr("192.0.2.1"),
	}
	got, err := auditLogToProto(r)
	require.NoError(t, err)
	oldValue, err := structpb.NewStruct(map[string]any{"display_name": "A", "n": 1})
	require.NoError(t, err)
	want := &iamv1.AuditLog{
		Name: "auditLogs/" + id.String(), Source: "iam", ActorType: commonv1.PrincipalType_PRINCIPAL_TYPE_USER,
		ActorId: logSvcUser.String(), ActorDisplayName: "Alice", ActorTenant: "tenants/" + logSvcTenant.String(),
		SessionId: "s-1", Method: "/iot.iam.v1.UserService/DeleteUser", Permission: "iam:user:delete",
		Action: "deleted", ResourceType: "iam.iot/User", ResourceName: "users/1", OldValue: oldValue,
		ChangedFields: []string{"display_name"}, Truncated: true, Result: iamv1.AuditLog_RESULT_SUCCEEDED,
		RequestId: "req", TraceId: "trace", ClientIp: "192.0.2.1", OccurTime: timestamppb.New(at),
		ReceiveTime: timestamppb.New(at.Add(time.Second)), Tenant: "tenants/" + logSvcTenant.String(),
	}
	assert.True(t, proto.Equal(want, got), "got %v", got)

	// 副本：tenant 为被操作租户，source_audit_log 指向原记录；空的可空字段输出空串。
	src := idgen.NewV7At(at)
	mirror := &biz.AuditRecord{
		ID: id, CreatedAt: at, TenantID: biz.PlatformTenantID, ReceivedAt: at, Source: "iam",
		ActorType: biz.AuditActorService, ActorID: "iam-cli", Action: "updated", ResourceType: "iam.iot/Tenant",
		Result: biz.LogResultFailed, ErrorReason: "X", NewValue: []byte(`{}`), SourceID: src,
		OriginTenantID: logSvcOther,
	}
	got, err = auditLogToProto(mirror)
	require.NoError(t, err)
	assert.Equal(t, "tenants/"+logSvcOther.String(), got.GetTenant())
	assert.Equal(t, "auditLogs/"+src.String(), got.GetSourceAuditLog())
	assert.Empty(t, got.GetActorTenant())
	assert.Empty(t, got.GetClientIp())
	assert.Nil(t, got.GetOldValue())
	assert.NotNil(t, got.GetNewValue())
	assert.Equal(t, commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE, got.GetActorType())
	assert.Equal(t, iamv1.AuditLog_RESULT_FAILED, got.GetResult())

	for _, kind := range []biz.AuditActorType{biz.AuditActorApp, biz.AuditActorDevice, biz.AuditActorUnspecified} {
		_, ok := auditActorTypesToProto[kind]
		assert.True(t, ok, kind)
	}

	// 前后值不是 JSON 对象时报错，不返回半成品。
	for _, bad := range []*biz.AuditRecord{{ID: id, OldValue: []byte(`[1]`)}, {ID: id, NewValue: []byte(`x`)}} {
		_, err := auditLogToProto(bad)
		assert.Error(t, err)
	}
}

func TestLoginLogToProto(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 11, 3, 4, 5, 6, 0, time.UTC)
	id, sid := idgen.NewV7At(at), uuid.New()
	code := "acme"
	got := loginLogToProto(&biz.LoginLog{ID: id, LoginLogEntry: biz.LoginLogEntry{
		TenantID: logSvcTenant, UserID: logSvcUser, Username: "alice", Event: biz.LoginEventLogin, Succeeded: true,
		ClientIP: netip.MustParseAddr("2001:db8::1"), UserAgent: "ua", SessionID: sid, AttemptedTenantCode: &code,
		At: at,
	}})
	assert.True(t, proto.Equal(&iamv1.LoginLog{
		Name: "loginLogs/" + id.String(), User: "users/" + logSvcUser.String(), Username: "alice",
		Event: iamv1.LoginLog_EVENT_LOGIN, Result: iamv1.LoginLog_RESULT_SUCCEEDED, ClientIp: "2001:db8::1",
		UserAgent: "ua", Session: "users/" + logSvcUser.String() + "/sessions/" + sid.String(),
		OccurTime: timestamppb.New(at), AttemptedTenantCode: "acme",
	}, got), "got %v", got)

	got = loginLogToProto(&biz.LoginLog{ID: id, LoginLogEntry: biz.LoginLogEntry{
		Username: "bob", Event: biz.LoginEventRefreshTokenReused, FailureReason: biz.LoginFailBadCredentials, At: at,
	}})
	assert.Equal(t, iamv1.LoginLog_RESULT_FAILED, got.GetResult())
	assert.Equal(t, "bad_credentials", got.GetFailureReason())
	assert.Equal(t, iamv1.LoginLog_EVENT_REFRESH_TOKEN_REUSED, got.GetEvent())
	assert.Empty(t, got.GetUser())
	assert.Empty(t, got.GetSession())
	assert.Empty(t, got.GetClientIp())
	assert.Empty(t, got.GetAttemptedTenantCode())
	for _, e := range []biz.LoginEvent{biz.LoginEventLogout, biz.LoginEventChangeExpiredPassword} {
		assert.Contains(t, loginLogEventValues, e)
	}
}
