package data

import (
	"context"
	"crypto/ed25519"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	_ "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1" // 核对告警与告警导出权限。
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/data/v1" // 核对共享契约中的权限声明。
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1" // 核对规则发布与更正任务权限。
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

func TestPermissionContracts(t *testing.T) {
	t.Parallel()
	found := map[string]bool{}
	protoregistry.GlobalFiles.RangeFiles(func(f protoreflect.FileDescriptor) bool {
		services := f.Services()
		for i := range services.Len() {
			methods := services.Get(i).Methods()
			for j := range methods.Len() {
				options := methods.Get(j).Options()
				if options == nil || !proto.HasExtension(options, commonv1.E_Auth) {
					continue
				}
				rule, ok := proto.GetExtension(options, commonv1.E_Auth).(*commonv1.AuthRule)
				if ok {
					found[rule.GetPermission()] = true
				}
			}
		}
		return true
	})
	var extra []string
	for _, code := range biz.PermissionCodes() {
		if !found[code] {
			extra = append(extra, code)
		}
	}
	// 平台告警查询与设备告警共用读 RPC。额外安全权限由业务层按对象检查。
	require.Equal(t, []string{"alarm:security:read"}, extra)
}

type unavailableKeys struct{}

func (unavailableKeys) PublicKey(context.Context, string) (ed25519.PublicKey, error) {
	return nil, errors.New("JWKS 暂不可用")
}

func TestSignedUserToken(t *testing.T) {
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	keys, err := authn.NewKeySet(&k)
	require.NoError(t, err)
	clk := clock.NewFake(time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC))
	cfg := authn.DefaultUserTokenConfig()
	issuer, err := authn.NewUserTokenIssuer(cfg, keys, clk, idgen.V7{})
	require.NoError(t, err)
	verifier, err := authn.NewUserTokenVerifier(cfg, keys, clk)
	require.NoError(t, err)
	verify := TokenVerifier{Verifier: verifier, Clock: clk}
	token, c, err := issuer.Issue(authn.UserClaims{
		Subject: idgen.NewString(), SessionID: idgen.NewString(),
		TenantID: sampleTenant, Roles: []string{"reader"}, UserVersion: 2, PermVersion: 12, DataScope: principal.ScopeSelf,
	})
	require.NoError(t, err)
	id, err := verify.Verify(t.Context(), token)
	require.NoError(t, err)
	require.Equal(t, c.Principal(), id.Principal)
	require.Equal(t, c.UserVersion, id.UserVersion)
	require.Equal(t, c.SessionID, id.ClientID.String())
	_, err = verify.Verify(t.Context(), "invalid")
	require.ErrorIs(t, err, biz.ErrTokenInvalid)
	for _, field := range []string{"tid", "sub", "sid", "orgs", "tenantless"} {
		invalidClaims := *c
		want := biz.ErrTokenInvalid
		switch field {
		case "tid":
			invalidClaims.TenantID = "invalid"
		case "sub":
			invalidClaims.Subject = "invalid"
		case "sid":
			invalidClaims.SessionID = "invalid"
		case "orgs":
			invalidClaims.OrgIDs = []string{"invalid"}
		case "tenantless":
			invalidClaims.PlatformAdmin = true
			invalidClaims.TenantID = ""
			want = biz.ErrDenied
		}
		_, err = userIdentity(&invalidClaims, clk.Now())
		require.ErrorIs(t, err, want)
	}
	broken, err := authn.NewUserTokenVerifier(cfg, unavailableKeys{}, clk)
	require.NoError(t, err)
	_, err = (TokenVerifier{Verifier: broken, Clock: clk}).Verify(t.Context(), token)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	for _, step := range []time.Duration{cfg.TTL, cfg.Leeway + time.Second} {
		clk.Advance(step)
		_, err = verify.Verify(t.Context(), token)
		require.ErrorIs(t, err, biz.ErrExpired)
	}
}

func TestAuthorizationAndVersion(t *testing.T) {
	t.Parallel()
	grant := authz.Grant{Permissions: []string{"data:property:read"}, Version: 5}
	provider := authz.RoleProviderFunc(func(_ context.Context, tenant, role string) (authz.Grant, error) {
		if tenant != sampleTenant || role == "down" {
			return authz.Grant{}, biz.ErrUnavailable
		}
		if role == "deleted" {
			return authz.Grant{}, errorx.NotFound("ROLE_NOT_FOUND", "角色已删除")
		}
		return grant, nil
	})
	p := Permissions{Provider: provider, Authorizer: authz.New(provider)}
	user := &principal.Principal{TenantID: sampleTenant, Type: principal.TypeUser, Roles: []string{"viewer"}, PermVersion: 5}
	got, err := p.Allowed(t.Context(), user, biz.PermissionCodes())
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"data:property:read": true}, got)
	user.PermVersion = 4
	_, err = p.Allowed(t.Context(), user, biz.PermissionCodes())
	require.ErrorIs(t, err, biz.ErrRefresh)
	tid := uuid.MustParse(sampleTenant)
	v, ok, err := p.CurrentVersion(t.Context(), tid, []string{"deleted", "viewer"})
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int64(5), v)
	_, ok, err = p.CurrentVersion(t.Context(), tid, []string{"deleted"})
	require.NoError(t, err)
	require.False(t, ok)
	_, _, err = p.CurrentVersion(t.Context(), tid, []string{"down"})
	require.ErrorIs(t, err, biz.ErrUnavailable)
	user.PermVersion = 5
	user.Roles = []string{"down"}
	_, err = p.Allowed(t.Context(), user, biz.PermissionCodes())
	require.ErrorIs(t, err, biz.ErrUnavailable)
}

type directoryStub struct {
	devicev1.InternalServiceClient
	f func(context.Context, *devicev1.ResolveDeviceTargetsRequest) (*devicev1.ResolveDeviceTargetsResponse, error)
}

func (d directoryStub) ResolveDeviceTargets(ctx context.Context, req *devicev1.ResolveDeviceTargetsRequest,
	_ ...grpc.CallOption,
) (*devicev1.ResolveDeviceTargetsResponse, error) {
	return d.f(ctx, req)
}

func TestDeviceResolution(t *testing.T) {
	ctx := principal.WithToken(t.Context(), "caller")
	ids := []uuid.UUID{uuid.UUID(idgen.New()), uuid.UUID(idgen.New())}
	scope := biz.ScopeSnapshot{Scope: principal.ScopeSelf, Creator: "user:" + idgen.NewString()}
	tenant := uuid.MustParse(sampleTenant)
	stub := directoryStub{f: func(ctx context.Context, req *devicev1.ResolveDeviceTargetsRequest) (*devicev1.ResolveDeviceTargetsResponse, error) {
		_, ok := principal.Token(ctx)
		require.False(t, ok)
		require.Equal(t, sampleTenant, req.GetTenantId())
		require.Equal(t, []string{ids[0].String(), ids[1].String()}, req.GetDeviceIds().GetDeviceIds())
		require.Equal(t, scope.Creator, req.GetScope().GetCreator())
		require.Equal(t, int32(1000), req.GetPageSize())
		return &devicev1.ResolveDeviceTargetsResponse{Targets: []*devicev1.DeviceTarget{{DeviceId: ids[0].String()}}}, nil
	}}
	d := DeviceDirectory{Client: stub}
	visible, err := d.Visible(ctx, tenant, scope, ids)
	require.NoError(t, err)
	require.Equal(t, ids[:1], visible)
	empty, err := (DeviceDirectory{}).Visible(ctx, tenant, biz.ScopeSnapshot{}, ids)
	require.NoError(t, err)
	require.Empty(t, empty)
}

type signalLog struct {
	down, restored, reset bool
	tenant, user          uuid.UUID
	revoked               []uuid.UUID
	minimum, pv, org      int64
	disabled              time.Time
}

func (s *signalLog) UpstreamDown()                { s.down = true }
func (s *signalLog) UpstreamRestored()            { s.restored = true }
func (s *signalLog) TenantOverflow(tid uuid.UUID) { s.tenant = tid }
func (s *signalLog) PermissionChanged(tid uuid.UUID, pv, org int64) {
	s.tenant, s.pv, s.org = tid, pv, org
}
func (s *signalLog) PermissionReset() { s.reset = true }
func (s *signalLog) SessionsRevoked(tid, uid uuid.UUID, ids []uuid.UUID) {
	s.tenant, s.user, s.revoked = tid, uid, ids
}

func (s *signalLog) UserVersionRaised(tid, uid uuid.UUID, v int64) {
	s.tenant, s.user, s.minimum = tid, uid, v
}

func (s *signalLog) TenantDisabled(tid uuid.UUID, when time.Time) { s.tenant, s.disabled = tid, when }

func domain(t *testing.T, typ string, occur *timestamppb.Timestamp, payload proto.Message) *mq.Message {
	t.Helper()
	body, err := anypb.New(payload)
	require.NoError(t, err)
	event := &eventv1.DomainEvent{TenantId: sampleTenant, OccurTime: occur, Payload: body}
	return &mq.Message{Header: nats.Header{mq.HeaderTenant: {sampleTenant}, mq.HeaderType: {typ}}, Data: marshal(t, event)}
}

func TestPermissionAndConnectionEvents(t *testing.T) {
	s := &signalLog{}
	az := authz.New(nil)
	az.ObserveVersion(sampleTenant, 4)
	h := Handlers(az, 1000, s, clock.Real(), recorder(t))[0]
	require.Equal(t, iamclient.SubjectPermissionChanged, h.Subject())
	payload := &iamv1.PermissionChangedPayload{PermVersion: 4, OrgTreeVersion: 1}
	send := func() error {
		return h.Handle(t.Context(), domain(t, iamclient.TypePermissionChanged, timestamppb.Now(), payload))
	}
	require.ErrorIs(t, send(), broadcast.ErrIgnored)
	require.Equal(t, int64(1), s.org)
	payload.PermVersion = 5
	payload.OrgTreeVersion = 2
	require.NoError(t, send())
	require.Equal(t, int64(5), s.pv)
	az.ObserveVersion(sampleTenant, 6)
	payload.PermVersion = 6
	require.ErrorIs(t, send(), broadcast.ErrIgnored)
	require.Equal(t, int64(6), s.pv)
	h.Reset()
	require.True(t, s.reset)
	s.tenant = uuid.Nil()
	connectionEvent(s, mq.ConnEvent{Kind: mq.ConnDisconnected})
	connectionEvent(s, mq.ConnEvent{Kind: mq.ConnReconnected})
	connectionEvent(s, mq.ConnEvent{Kind: mq.ConnSlowConsumer, Subject: iamclient.SubjectPermissionChanged})
	require.True(t, s.down && s.restored)
	require.Equal(t, uuid.Nil(), s.tenant)
	id := idgen.New()
	connectionEvent(s, mq.ConnEvent{Kind: mq.ConnSlowConsumer, Subject: mq.RealtimeFilter(id)})
	require.Equal(t, uuid.UUID(id), s.tenant)
}

func TestRevocationEvents(t *testing.T) {
	now := clock.Real().Now()
	ts := timestamppb.New(now)
	uid, sid := idgen.NewString(), idgen.NewString()
	for _, tc := range []struct {
		name  string
		value *iamv1.TokenRevokedPayload
		ok    bool
	}{
		{"注销", &iamv1.TokenRevokedPayload{UserId: uid, SessionIds: []string{sid}}, true},
		{"角色变化", &iamv1.TokenRevokedPayload{UserId: uid, RefreshAllowed: true, MinUserVersion: 2}, true},
		{"不相关会话字段", &iamv1.TokenRevokedPayload{UserId: uid, RefreshAllowed: true, MinUserVersion: 2, SessionIds: []string{"bad"}}, true},
		{"缺用户", &iamv1.TokenRevokedPayload{SessionIds: []string{sid}}, false},
		{"缺会话", &iamv1.TokenRevokedPayload{UserId: uid}, false},
		{"部分会话非法", &iamv1.TokenRevokedPayload{UserId: uid, SessionIds: []string{sid, "bad"}}, false},
		{"缺版本", &iamv1.TokenRevokedPayload{UserId: uid, RefreshAllowed: true}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &signalLog{}
			h := Handlers(nil, 1000, s, clock.NewFake(now), recorder(t))[1]
			require.Equal(t, mq.DomainSubject("iam", "token", "revoked"), h.Subject())
			err := h.Handle(t.Context(), domain(t, ceRevoked, ts, tc.value))
			h.Reset()
			if !tc.ok {
				require.Error(t, err)
				require.Equal(t, signalLog{}, *s)
				return
			}
			require.NoError(t, err)
			require.Equal(t, uid, s.user.String())
			if tc.value.GetRefreshAllowed() {
				require.Equal(t, int64(2), s.minimum)
			} else {
				require.Equal(t, []uuid.UUID{uuid.MustParse(sid)}, s.revoked)
			}
		})
	}
	s := &signalLog{}
	h := Handlers(nil, 1000, s, clock.NewFake(now), recorder(t))[2]
	require.Equal(t, mq.DomainSubject("iam", "tenant", "disabled"), h.Subject())
	p := &iamv1.TenantStateChangedPayload{}
	require.Error(t, h.Handle(t.Context(), domain(t, tenantDisabled, ts, p)))
	p.Disabled = true
	require.Error(t, h.Handle(t.Context(), domain(t, tenantDisabled, ts, p)))
	p.ChangeTime = ts
	require.Error(t, h.Handle(t.Context(), domain(t, tenantDisabled, nil, p)))
	old := timestamppb.New(now.Add(-21 * time.Minute))
	require.ErrorIs(t, h.Handle(t.Context(), domain(t, tenantDisabled, old, p)), broadcast.ErrIgnored)
	require.True(t, s.disabled.IsZero())
	require.NoError(t, h.Handle(t.Context(), domain(t, tenantDisabled, ts, p)))
	require.True(t, s.disabled.Equal(now))
}
