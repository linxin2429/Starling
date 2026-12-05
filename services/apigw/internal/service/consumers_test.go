package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/biz/mock"
)

var (
	evTenant  = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000a1")
	evUser    = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000b1")
	evSession = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-0000000000c1")
	evNow     = time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC)
)

// delivery 构造一条 DOMAIN 投递：ce-type、ce-tenant 与 DomainEvent（payload 为 nil 时不带载荷）。
func delivery(t *testing.T, ceType, ceTenant string, de *eventv1.DomainEvent, payload proto.Message) *mq.Delivery {
	t.Helper()
	if payload != nil {
		a, err := anypb.New(payload)
		require.NoError(t, err)
		de.Payload = a
	}
	data, err := proto.Marshal(de)
	require.NoError(t, err)
	h := nats.Header{mq.HeaderType: {ceType}, mq.HeaderTenant: {ceTenant}}
	return &mq.Delivery{Message: mq.Message{Subject: "dom.iam.x.y", Header: h, Data: data}}
}

func newDomainEvent(version int64, occur time.Time) *eventv1.DomainEvent {
	return &eventv1.DomainEvent{
		TenantId: evTenant.String(), AggregateVersion: version, OccurTime: timestamppb.New(occur),
	}
}

// fakeRevocations 记录写入的吊销事件。
type fakeRevocations struct {
	got []biz.Revocation
	err error
}

func (f *fakeRevocations) ApplyRevocation(_ context.Context, r biz.Revocation, _ time.Duration) error {
	f.got = append(f.got, r)
	return f.err
}

// nopMetrics 是不记录的指标实现。
type nopMetrics struct{}

func (nopMetrics) RevocationEvent(string, string)             { /* 不记录 */ }
func (nopMetrics) RevocationLag(float64)                      { /* 不记录 */ }
func (nopMetrics) EpochReset(string)                          { /* 不记录 */ }
func (nopMetrics) TenantStateEvent(string)                    { /* 不记录 */ }
func (nopMetrics) TenantStateLag(float64)                     { /* 不记录 */ }
func (nopMetrics) TenantStateRebuild(string, string, float64) { /* 不记录 */ }
func (nopMetrics) DelegationAudit(bool)                       { /* 不记录 */ }

func TestRevocationHandler(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(evNow)
	sessions := &iamv1.TokenRevokedPayload{
		UserId: evUser.String(), SessionIds: []string{evSession.String()},
		Reason: iamv1.TokenRevokedPayload_REASON_FORCE_LOGOUT,
	}
	uv := &iamv1.TokenRevokedPayload{UserId: evUser.String(), RefreshAllowed: true, MinUserVersion: 4}
	tenant := evTenant.String()
	cases := []struct {
		name     string
		d        func(t *testing.T) *mq.Delivery
		writeErr error
		want     func(t *testing.T, err error)
		wantRev  *biz.Revocation
	}{
		{name: "吊销会话", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeRevoked, tenant, newDomainEvent(0, evNow), sessions)
		}, wantRev: &biz.Revocation{
			TenantID: evTenant, UserID: evUser, SessionIDs: []uuid.UUID{evSession}, OccurTime: evNow,
		}},
		{name: "提升 uv 下限", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeRevoked, tenant, newDomainEvent(0, evNow), uv)
		}, wantRev: &biz.Revocation{
			TenantID: evTenant, UserID: evUser, RefreshAllowed: true, MinUserVersion: 4, OccurTime: evNow,
		}},
		{name: "未知 ce-type 跳过", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, "iot.iam.user.created.v1", tenant, newDomainEvent(0, evNow), sessions)
		}, want: func(t *testing.T, err error) { assert.ErrorIs(t, err, mq.ErrSkip) }},
		{name: "消息体无法解码", d: func(*testing.T) *mq.Delivery {
			h := nats.Header{mq.HeaderType: {ceTypeRevoked}, mq.HeaderTenant: {tenant}}
			return &mq.Delivery{Message: mq.Message{Header: h, Data: []byte{0xff, 0xff}}}
		}, want: wantPermanent},
		{name: "tenant_id 与 ce-tenant 不一致", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeRevoked, uuid.NewString(), newDomainEvent(0, evNow), sessions)
		}, want: wantPermanent},
		{name: "缺少 tenant_id", d: func(t *testing.T) *mq.Delivery {
			de := newDomainEvent(0, evNow)
			de.TenantId = ""
			return delivery(t, ceTypeRevoked, tenant, de, sessions)
		}, want: wantPermanent},
		{name: "缺少 occur_time", d: func(t *testing.T) *mq.Delivery {
			de := newDomainEvent(0, evNow)
			de.OccurTime = nil
			return delivery(t, ceTypeRevoked, tenant, de, sessions)
		}, want: wantPermanent},
		{name: "缺少载荷", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeRevoked, tenant, newDomainEvent(0, evNow), nil)
		}, want: wantPermanent},
		{name: "载荷类型不符", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeRevoked, tenant, newDomainEvent(0, evNow), &iamv1.TenantCreatedPayload{})
		}, want: wantPermanent},
		{name: "user_id 非法", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeRevoked, tenant, newDomainEvent(0, evNow), &iamv1.TokenRevokedPayload{UserId: "u1"})
		}, want: wantPermanent},
		{name: "session_id 非法", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeRevoked, tenant, newDomainEvent(0, evNow),
				&iamv1.TokenRevokedPayload{UserId: evUser.String(), SessionIds: []string{"s1"}})
		}, want: wantPermanent},
		{name: "内容不合法", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeRevoked, tenant, newDomainEvent(0, evNow),
				&iamv1.TokenRevokedPayload{UserId: evUser.String()})
		}, want: wantPermanent},
		{name: "已过期跳过", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeRevoked, tenant, newDomainEvent(0, evNow.Add(-20*time.Minute)), sessions)
		}, want: func(t *testing.T, err error) { assert.ErrorIs(t, err, mq.ErrSkip) }},
		{name: "写入失败退避重投", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeRevoked, tenant, newDomainEvent(0, evNow), sessions)
		}, writeErr: biz.ErrStateUnavailable, want: func(t *testing.T, err error) {
			require.ErrorIs(t, err, biz.ErrStateUnavailable)
			assert.False(t, mq.IsPermanent(err))
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			w := &fakeRevocations{err: c.writeErr}
			a, err := biz.NewRevocationApplier(w, nopMetrics{}, clk, 20*time.Minute)
			require.NoError(t, err)
			err = RevocationHandler(a)(context.Background(), c.d(t))
			if c.want != nil {
				c.want(t, err)
			} else {
				require.NoError(t, err)
			}
			if c.wantRev != nil {
				require.Len(t, w.got, 1)
				assert.Equal(t, *c.wantRev, w.got[0])
			}
		})
	}
}

func wantPermanent(t *testing.T, err error) {
	t.Helper()
	require.True(t, mq.IsPermanent(err), "%v", err)
	assert.ErrorIs(t, err, biz.ErrInvalidEvent)
}

func TestTenantStateHandler(t *testing.T) {
	t.Parallel()
	tenant := evTenant.String()
	rec := func(s biz.TenantStatus, v int64) biz.TenantRecord {
		return biz.TenantRecord{TenantID: evTenant, Entry: biz.TenantEntry{Status: s, Version: v}}
	}
	cases := []struct {
		name    string
		d       func(t *testing.T) *mq.Delivery
		merge   *biz.TenantRecord
		result  biz.MergeResult
		mergeEr error
		want    func(t *testing.T, err error)
	}{
		{name: "created 写正常", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeTenantCreated, tenant, newDomainEvent(1, evNow), &iamv1.TenantCreatedPayload{Code: "c"})
		}, merge: new(rec(biz.TenantActive, 1)), result: biz.MergeApplied},
		{name: "disabled 写停用", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeTenantDisabled, tenant, newDomainEvent(3, evNow),
				&iamv1.TenantStateChangedPayload{Disabled: true})
		}, merge: new(rec(biz.TenantDisabled, 3)), result: biz.MergeStale},
		{name: "enabled 写正常", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeTenantEnabled, tenant, newDomainEvent(4, evNow), &iamv1.TenantStateChangedPayload{})
		}, merge: new(rec(biz.TenantActive, 4)), result: biz.MergeApplied},
		{name: "enabled 的载荷为停用", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeTenantEnabled, tenant, newDomainEvent(4, evNow),
				&iamv1.TenantStateChangedPayload{Disabled: true})
		}, want: wantPermanent},
		{name: "disabled 的载荷为启用", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeTenantDisabled, tenant, newDomainEvent(4, evNow), &iamv1.TenantStateChangedPayload{})
		}, want: wantPermanent},
		{name: "版本为 0", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeTenantCreated, tenant, newDomainEvent(0, evNow), &iamv1.TenantCreatedPayload{})
		}, want: wantPermanent},
		{name: "created 无法解码", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeTenantCreated, uuid.NewString(), newDomainEvent(1, evNow), &iamv1.TenantCreatedPayload{})
		}, want: wantPermanent},
		{name: "写入失败退避重投", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, ceTypeTenantCreated, tenant, newDomainEvent(1, evNow), &iamv1.TenantCreatedPayload{})
		}, merge: new(rec(biz.TenantActive, 1)), mergeEr: biz.ErrStateUnavailable, want: func(t *testing.T, err error) {
			require.ErrorIs(t, err, biz.ErrStateUnavailable)
			assert.False(t, mq.IsPermanent(err))
		}},
		{name: "未知 ce-type 跳过", d: func(t *testing.T) *mq.Delivery {
			return delivery(t, "iot.iam.tenant.updated.v1", tenant, newDomainEvent(1, evNow), &iamv1.TenantUpdatedPayload{})
		}, want: func(t *testing.T, err error) { assert.ErrorIs(t, err, mq.ErrSkip) }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			store := mock.NewMockTenantStateStore(ctrl)
			if c.merge != nil {
				store.EXPECT().MergeEvent(gomock.Any(), *c.merge, int64(1000)).Return(c.result, c.mergeEr)
			}
			states, err := biz.NewTenantStates(store, mock.NewMockTenantStateSource(ctrl),
				mock.NewMockStateReader(ctrl), nopMetrics{}, clock.NewFake(evNow),
				slog.New(slog.NewTextHandler(io.Discard, nil)),
				biz.TenantStateConfig{
					PageSize: 10, MinInterval: time.Second, MaxVersionJump: 1000, RetryBackoff: biz.DefaultRecoveryBackoff,
				})
			require.NoError(t, err)
			err = TenantStateHandler(states)(context.Background(), c.d(t))
			if c.want != nil {
				c.want(t, err)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestConsumerResult(t *testing.T) {
	t.Parallel()
	assert.NoError(t, consumerResult(nil))
	assert.ErrorIs(t, consumerResult(biz.ErrEventExpired), mq.ErrSkip)
	assert.True(t, mq.IsPermanent(consumerResult(biz.ErrInvalidEvent)))
	other := errors.New("暂时失败")
	assert.Equal(t, other, consumerResult(other))
	assert.Equal(t, []string{"dom.iam.token.revoked"}, RevocationSubjects())
	assert.Equal(t, []string{"dom.iam.tenant.created", "dom.iam.tenant.disabled", "dom.iam.tenant.enabled"},
		TenantStateSubjects())
}
