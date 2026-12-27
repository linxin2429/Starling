package biz

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

func TestRequestReplay(t *testing.T) {
	for _, tc := range []struct {
		name            string
		mode            Mode
		state           State
		locked          bool
		recorded, first *errorx.Error
		want            error
	}{
		{"creating", Async, Created, true, nil, nil, ErrConflict},
		{"recoverable", Async, Created, false, nil, nil, nil},
		{"queued", Async, Queued, true, nil, nil, nil},
		{"rejected before return", Async, Failed, false, ErrRejected, ErrRejected, ErrRejected},
		{"failed after return", Async, Failed, false, ErrSuperseded, nil, nil},
		{"sync in flight", Sync, Sent, false, nil, nil, ErrConflict},
		{"sync success", Sync, Succeeded, false, nil, nil, nil},
		{"sync offline", Sync, Failed, false, ErrOffline, nil, ErrOffline},
		{"sync deadline", Sync, Timeout, false, nil, nil, ErrTimeout},
		{"sync reply", Sync, Failed, false, nil, nil, ErrReply},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			req := Request{ID: idgen.New(), Method: "invoke"}
			c := sample(f.clk.Now(), tc.mode, tc.state)
			c.TenantID = f.product.TenantID
			if tc.locked {
				c.DispatchUntil = f.clk.Now().Add(lease)
			}
			if tc.recorded != nil {
				c.ErrorReason = tc.recorded.Reason()
			}
			if errors.Is(tc.want, ErrReply) {
				c.ReplyCode, c.ReplyMessage = 400, "invalid"
			}
			require.NoError(t, f.store.Create(t.Context(), c, req))
			if tc.first != nil {
				f.store.saved.ErrorReason = tc.first.Reason()
			}
			f.input.Request = req
			f.user.DataScope = principal.ScopeSelf
			// 无空闲同步名额，且无法再次取得产品配置，重复请求仍然必须只使用已存记录。
			release, err := f.syncLimit.acquire(c.TenantID)
			require.NoError(t, err)
			defer release()
			f.productErr = context.DeadlineExceeded
			got, err := f.send(t)
			require.ErrorIs(t, err, tc.want)
			if err != nil {
				md := errorx.From(err).Metadata()
				require.Equal(t, c.Name(), md["command"])
				if errors.Is(tc.want, ErrReply) {
					require.Equal(t, "400", md["reply_code"])
					require.Equal(t, c.ReplyMessage, md["reply_message"])
				}
			}
			if !errors.Is(tc.want, ErrConflict) {
				require.Equal(t, c, got)
			}
			// 唯一键冲突时再次读取应走同一分支。
			a, err := caller(f.asUser(t))
			require.NoError(t, err)
			repeated, err := f.createError(f.asUser(t), a, req, ErrDuplicate)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, got, repeated)
			f.resolveErr = ErrDeviceNotFound
			_, err = f.send(t)
			require.ErrorIs(t, err, ErrDeviceNotFound)
			f.input.Hash[4]++
			_, err = f.send(t)
			require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
			require.Contains(t, errorx.From(err).Metadata(), "field.request_id")
			require.Empty(t, f.sent)
			require.Empty(t, f.scheduled)
		})
	}
}

func TestInterruptedBroadcastReplay(t *testing.T) {
	f := newFixture(t)
	req := Request{ID: idgen.New(), Method: "broadcast"}
	b := Broadcast{Key: Key{TenantID: f.product.TenantID, ID: idgen.New()}, CreatedAt: f.clk.Now()}
	require.NoError(t, f.store.CreateBroadcast(t.Context(), b, req))
	f.productErr = context.DeadlineExceeded
	in := BroadcastInput{Request: req}
	_, err := f.CreateBroadcast(f.asUser(t), in)
	require.ErrorIs(t, err, ErrConflict)
	require.Equal(t, b.Name(), errorx.From(err).Metadata()["broadcast"])
	f.store.broadcast.AuditedAt = f.clk.Now().Add(time.Minute)
	got, err := f.CreateBroadcast(f.asUser(t), in)
	require.NoError(t, err)
	require.Equal(t, b.ID, got.ID)
	require.True(t, got.FinishedAt.IsZero())
	f.user.DataScope = principal.ScopeOrg
	_, err = f.CreateBroadcast(f.asUser(t), in)
	require.ErrorIs(t, err, ErrDenied)
	require.Zero(t, f.queue.limited)
}

func TestListBounds(t *testing.T) {
	now := testClock().Now()
	for _, tc := range []struct {
		name  string
		input Query
		span  time.Duration
	}{
		{"defaults", Query{}, 24 * time.Hour},
		{"only lower", Query{From: now.Add(-2 * time.Hour)}, 2 * time.Hour},
		{"only upper", Query{Until: now.Add(-2 * time.Hour)}, 24 * time.Hour},
		{"seven days", Query{From: now.Add(-7 * 24 * time.Hour)}, 7 * 24 * time.Hour},
		{"device", Query{DeviceID: idgen.New()}, 30 * 24 * time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			_, page, err := f.List(f.asUser(t), tc.input)
			require.NoError(t, err)
			require.Equal(t, tc.span, page.Until.Sub(page.From))
			page.BeforeID = idgen.New()
			f.clk.Advance(time.Second)
			_, next, err := f.List(f.asUser(t), page)
			require.NoError(t, err)
			require.Equal(t, page.From, next.From)
			require.Equal(t, page.Until, next.Until)
			require.Equal(t, page.RetainFrom.Add(time.Second), next.RetainFrom)
		})
	}
	f := newFixture(t)
	release, err := f.listLimit.acquire(f.product.TenantID)
	require.NoError(t, err)
	defer release()
	_, _, err = f.List(f.asUser(t), Query{})
	require.ErrorIs(t, err, ErrRate)
}
