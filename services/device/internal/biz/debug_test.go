package biz_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

const (
	debugKey  = "a1B2c3D4e5F"
	debugName = "test-0001"
	debugSys  = "/sys/" + debugKey + "/" + debugName + "/thing/"
	debugUser = "/" + debugKey + "/" + debugName + "/user/data/real"
)

type debugEnv struct {
	uc       *biz.DebugUsecase
	limiter  *mock.MockRateLimiter
	reader   *mock.MockDebugDeviceReader
	products *mock.MockTopicClasses
	injector *mock.MockUplinkInjector
	audit    *mock.MockAuditor
	input    biz.DebugInput
	device   *biz.Device
	mid      uuid.UUID
	calls    []string
}

func newDebugEnv(t *testing.T) *debugEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &debugEnv{
		limiter: mock.NewMockRateLimiter(ctrl), reader: mock.NewMockDebugDeviceReader(ctrl),
		products: mock.NewMockTopicClasses(ctrl), injector: mock.NewMockUplinkInjector(ctrl),
		audit: mock.NewMockAuditor(ctrl), mid: idgen.New(),
		device: &biz.Device{
			ID: idgen.New(), TenantID: testTenant, ProductID: testProduct, ProductKey: debugKey,
			Name: debugName, Enabled: true,
		},
	}
	e.input = biz.DebugInput{
		TenantID: testTenant, DeviceID: e.device.ID, Topic: debugSys + "property/post", Payload: []byte{0xff},
	}
	e.uc = biz.NewDebugUsecase(biz.DebugDeps{
		Devices: e.reader, Products: e.products, Injector: e.injector, Limiter: e.limiter,
		Tx: directTx{mu: new(sync.Mutex), calls: &e.calls}, Auditor: e.audit,
		Clock: clock.Real(), IDs: idgen.NewSequence(e.mid),
	})
	return e
}

func (e *debugEnv) allow() {
	e.limiter.EXPECT().AllowN(gomock.Any(), testTenant, 1).Return(nil)
}

func (e *debugEnv) get() *gomock.Call {
	e.allow()
	return e.reader.EXPECT().Get(gomock.Any(), testTenant, e.device.ID)
}

func (e *debugEnv) classes() *gomock.Call {
	e.get().Return(e.device, nil)
	return e.products.EXPECT().Classes(gomock.Any(), e.device)
}

func (e *debugEnv) prepare() *gomock.Call {
	return e.injector.EXPECT().Prepare(e.device, e.mid, e.input.Topic, e.input.Payload)
}

func (e *debugEnv) record(action, reason string) *gomock.Call {
	entry := biz.AuditEntry{
		TenantID: testTenant, Entity: "device", Action: action, ResourceType: biz.DeviceResourceType,
		ResourceName: biz.DeviceResourceName(e.device.ID), ErrorReason: reason,
		New: &biz.DeviceDebugAudit{
			MID: e.mid, Topic: e.input.Topic, PayloadSize: int32(len(e.input.Payload)),
		},
	}
	return e.audit.EXPECT().Record(gomock.Any(), entry)
}

func TestDebugTopicACL(t *testing.T) {
	tests := []struct {
		name, path string
		access     topic.Access
		recheck    bool
		fresh      topic.Access
		want       bool
	}{
		{name: "property", path: debugSys + "property/post", want: true},
		{name: "event", path: debugSys + "event/fault/post", want: true},
		{name: "batch", path: debugSys + "batch/post", want: true},
		{name: "raw", path: debugSys + "model/up_raw", want: true},
		{name: "reply", path: debugSys + "property/post_reply"},
		{name: "service_reply", path: debugSys + "service/start_reply"},
		{name: "history", path: debugSys + "history/post"},
		{name: "pack", path: debugSys + "pack/post"},
		{name: "firmware", path: topic.Build(topic.KindOTAProgress, debugKey, debugName, "")},
		{name: "session", path: topic.Build(topic.KindCombineLogin, debugKey, debugName, "")},
		{name: "ntp", path: topic.Build(topic.KindNTP, debugKey, debugName, "")},
		{name: "other_device", path: topic.Build(topic.KindPropertyPost, debugKey, "sub-0002", "")},
		{name: "other_key", path: topic.Build(topic.KindEventPost, "anotherKey", debugName, "fault")},
		{name: "unknown", path: debugSys + "no_such_topic"},
		{name: "all", path: debugUser, access: topic.AccessAll, want: true},
		{name: "pub", path: debugUser, access: topic.AccessPub, want: true},
		{name: "sub", path: debugUser, access: topic.AccessSub, recheck: true, fresh: topic.AccessSub},
		{name: "absent", path: debugUser, recheck: true},
		{name: "new", path: debugUser, recheck: true, fresh: topic.AccessPub, want: true},
		{name: "new_permission", path: debugUser, access: topic.AccessSub, recheck: true, fresh: topic.AccessAll, want: true},
		{name: "other_user", path: strings.Replace(debugUser, debugName, "another", 1), access: topic.AccessAll},
		{name: "other_user_key", path: strings.Replace(debugUser, debugKey, "anotherKey", 1), access: topic.AccessAll},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newDebugEnv(t)
			e.input.Topic = tt.path
			e.classes().Return(debugClasses(tt.access), nil)
			if tt.recheck {
				e.products.EXPECT().RecheckClasses(gomock.Any(), e.device).Return(debugClasses(tt.fresh), tt.fresh != 0, nil)
			}
			published := false
			if tt.want {
				e.prepare().Return(biz.PublishUplink(func(context.Context) error {
					assert.Equal(t, []string{"tx"}, e.calls)
					published = true
					return nil
				}), nil)
				e.record("debug_requested", "").Return(nil)
			}
			mid, err := e.uc.Inject(t.Context(), e.input)
			assert.Equal(t, tt.want, published)
			if tt.want {
				require.NoError(t, err)
				assert.Equal(t, e.mid, mid)
				return
			}
			require.ErrorIs(t, err, biz.ErrDeviceDebugTopicNotAllowed)
			assert.Equal(t, tt.path, metaOf(t, err)["topic"])
			assert.Equal(t, uuid.Nil, mid)
			assert.Empty(t, e.calls)
		})
	}
}

func debugClasses(access topic.Access) []topic.Class {
	if access == 0 {
		return nil
	}
	return []topic.Class{{Path: "data/real", Access: access}}
}

func TestDebugPreparationStopsAtFailure(t *testing.T) {
	tests := []struct {
		name, reason, field string
		arrange             func(e *debugEnv)
	}{
		{"empty_topic", "INVALID_ARGUMENT", "topic", func(e *debugEnv) { e.input.Topic = "" }},
		{"long_topic", "INVALID_ARGUMENT", "topic", func(e *debugEnv) { e.input.Topic = strings.Repeat("测", 86) }},
		{"empty_payload", "INVALID_ARGUMENT", "payload", func(e *debugEnv) { e.input.Payload = nil }},
		{"large_payload", "INVALID_ARGUMENT", "payload", func(e *debugEnv) { e.input.Payload = make([]byte, 65537) }},
		{"rate", "RATE_LIMITED", "", func(e *debugEnv) {
			e.limiter.EXPECT().AllowN(gomock.Any(), testTenant, 1).Return(biz.RateLimited(time.Second))
		}},
		{"invisible", "DEVICE_NOT_FOUND", "", func(e *debugEnv) { e.get().Return(nil, biz.ErrDeviceNotFound) }},
		{"query_timeout", "UNAVAILABLE", "", func(e *debugEnv) { e.get().Return(nil, biz.ErrTimeout) }},
		{"disabled", "DEVICE_DISABLED", "", func(e *debugEnv) {
			e.device.Enabled = false
			e.get().Return(e.device, nil)
		}},
		{"deleted_product", "DEVICE_PRODUCT_NOT_FOUND", "", func(e *debugEnv) {
			e.classes().Return(nil, biz.ErrProductNotInCatalog)
		}},
		{"product_unavailable", "UNAVAILABLE", "", func(e *debugEnv) { e.classes().Return(nil, errBoom) }},
		{"invalid_topic", "INVALID_ARGUMENT", "topic", func(e *debugEnv) {
			e.input.Topic = "/invalid/#"
			e.classes().Return(nil, nil)
		}},
		{"recheck_deleted", "DEVICE_PRODUCT_NOT_FOUND", "", func(e *debugEnv) {
			e.input.Topic = debugUser
			e.classes().Return(nil, nil)
			e.products.EXPECT().RecheckClasses(gomock.Any(), e.device).Return(nil, false, biz.ErrProductNotInCatalog)
		}},
		{"recheck_error", "UNAVAILABLE", "", func(e *debugEnv) {
			e.input.Topic = debugUser
			e.classes().Return(nil, nil)
			e.products.EXPECT().RecheckClasses(gomock.Any(), e.device).Return(nil, false, errBoom)
		}},
		{"bad_envelope", "INTERNAL", "", func(e *debugEnv) {
			e.classes().Return(nil, nil)
			e.prepare().Return(nil, errorx.Internal(errorx.ReasonInternal, "invalid"))
		}},
		{"audit_not_committed", "UNAVAILABLE", "", func(e *debugEnv) {
			e.classes().Return(nil, nil)
			e.prepare().Return(nil, nil)
			e.record("debug_requested", "").Return(errBoom)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newDebugEnv(t)
			tt.arrange(e)
			mid, err := e.uc.Inject(t.Context(), e.input)
			require.Error(t, err)
			assert.Equal(t, tt.reason, errorx.ReasonOf(err))
			assert.Equal(t, uuid.Nil, mid)
			if tt.field != "" {
				assert.NotEmpty(t, fieldOf(t, err)[tt.field])
			}
		})
	}
}

func TestDebugClientCancellationAfterAudit(t *testing.T) {
	for _, reason := range []string{"success", errorx.ReasonUnavailable, errorx.ReasonTimeout} {
		t.Run(reason, func(t *testing.T) {
			e := newDebugEnv(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			e.classes().Return(nil, nil)
			e.record("debug_requested", "").DoAndReturn(func(context.Context, ...biz.AuditEntry) error {
				cancel()
				return nil
			})
			e.prepare().Return(biz.PublishUplink(func(pubCtx context.Context) error {
				assert.ErrorIs(t, ctx.Err(), context.Canceled)
				assert.NoError(t, pubCtx.Err())
				switch reason {
				case errorx.ReasonUnavailable:
					return biz.ErrUnavailable
				case errorx.ReasonTimeout:
					return biz.ErrTimeout.WithMetadata("mid", e.mid.String())
				default:
					return nil
				}
			}), nil)
			if reason != "success" {
				e.record("debug_failed", reason).DoAndReturn(func(auditCtx context.Context, _ ...biz.AuditEntry) error {
					assert.NoError(t, auditCtx.Err())
					return errBoom
				})
			}
			mid, err := e.uc.Inject(ctx, e.input)
			assert.Equal(t, e.mid, mid)
			if reason == "success" {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, errBoom)
			assert.Equal(t, reason, errorx.ReasonOf(err))
			if reason == errorx.ReasonTimeout {
				assert.Equal(t, e.mid.String(), metaOf(t, err)["mid"])
			}
		})
	}
}

// TestDebugPreparationDeadline 覆盖默认 5 秒、请求只剩 3.5 秒以及依赖没有按时返回的情形。
// 阻塞操作等待虚拟时钟推至截止时间；即使没有正常返回错误也不能在超时后发布。
func TestDebugPreparationDeadline(t *testing.T) {
	for _, step := range []string{"short", "read", "product", "recheck", "prepare", "audit", "late_commit"} {
		t.Run(step, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newDebugEnv(t)
				ctx := t.Context()
				want := 1500 * time.Millisecond
				switch step {
				case "short":
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, 3500*time.Millisecond)
					defer cancel()
					want = 0
					e.allow()
				case "read":
					e.get().DoAndReturn(func(ctx context.Context, _, _ uuid.UUID) (*biz.Device, error) {
						<-ctx.Done()
						return nil, ctx.Err()
					})
				case "product":
					e.classes().DoAndReturn(func(ctx context.Context, _ *biz.Device) ([]topic.Class, error) {
						<-ctx.Done()
						return nil, nil
					})
				case "recheck":
					e.input.Topic = debugUser
					e.classes().Return(nil, nil)
					e.products.EXPECT().RecheckClasses(gomock.Any(), e.device).DoAndReturn(
						func(ctx context.Context, _ *biz.Device) ([]topic.Class, bool, error) {
							<-ctx.Done()
							return nil, false, ctx.Err()
						})
				case "prepare":
					e.classes().Return(nil, nil)
					want += time.Millisecond
					e.prepare().DoAndReturn(func(*biz.Device, uuid.UUID, string, []byte) (biz.PublishUplink, error) {
						<-time.After(want)
						return nil, nil
					})
				case "audit", "late_commit":
					e.classes().Return(nil, nil)
					e.prepare().Return(nil, nil)
					e.record("debug_requested", "").DoAndReturn(func(ctx context.Context, _ ...biz.AuditEntry) error {
						<-ctx.Done()
						if step == "late_commit" {
							return nil
						}
						return ctx.Err()
					})
				}
				start := time.Now()
				mid, err := e.uc.Inject(ctx, e.input)
				require.ErrorIs(t, err, biz.ErrUnavailable)
				assert.Equal(t, uuid.Nil, mid)
				assert.Equal(t, want, time.Since(start))
			})
		})
	}
}

func TestDebugPublishDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newDebugEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		start := time.Now()
		e.classes().Return(nil, nil)
		e.record("debug_requested", "").DoAndReturn(func(ctx context.Context, _ ...biz.AuditEntry) error {
			<-time.After(1499 * time.Millisecond)
			return ctx.Err()
		})
		e.prepare().Return(biz.PublishUplink(func(pubCtx context.Context) error {
			<-pubCtx.Done()
			assert.Equal(t, 3499*time.Millisecond, time.Since(start))
			return biz.ErrTimeout.WithMetadata("mid", e.mid.String())
		}), nil)
		e.record("debug_failed", errorx.ReasonTimeout).DoAndReturn(func(ctx context.Context, _ ...biz.AuditEntry) error {
			<-ctx.Done()
			return ctx.Err()
		})
		_, err := e.uc.Inject(ctx, e.input)
		require.ErrorIs(t, err, biz.ErrTimeout)
		assert.Equal(t, e.mid.String(), metaOf(t, err)["mid"])
		assert.Equal(t, 4499*time.Millisecond, time.Since(start))
		assert.NoError(t, ctx.Err())
	})
}
