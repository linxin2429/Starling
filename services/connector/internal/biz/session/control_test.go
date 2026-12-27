package session

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func TestControlIdentityAndRevision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		l, w := f.online(t)
		s := l.Session()
		run := func(c biz.Control, expected biz.Outcome, n int) {
			t.Helper()
			result, deleted := f.HandleControl(t.Context(), c)
			require.Equal(t, expected, result)
			require.Equal(t, n, deleted)
		}
		c := biz.Control{Action: biz.KickSession, TenantID: s.TenantID, ClientID: s.ClientID(), Epoch: s.Epoch}
		run(c, biz.NotFound, 0)
		c.ClientID = "invalid"
		run(c, biz.NotFound, 0)
		c = biz.Control{
			Action: biz.KickDevice, Reason: string(biz.Disabled), TenantID: s.TenantID,
			DeviceID: s.DeviceID, Revision: s.Revision,
		}
		run(c, biz.NotFound, 0)
		c.Revision++
		c.TenantID = idgen.New()
		run(c, biz.NotFound, 0)
		c.TenantID = s.TenantID
		run(c, biz.Done, 1)
		require.False(t, l.Ready())
		require.False(t, l.CanAcknowledge())
		require.Equal(t, biz.NoSession, l.Deliver(&biz.Outbound{}, false).Result)
		require.Equal(t, biz.TakenOver, l.Publish(&biz.Message{}, nil).Result)
		synctest.Wait()
		require.True(t, w.Closed())
		require.Equal(t, biz.Disabled, l.Closing())
		run(c, biz.NotFound, 0)
		run(biz.Control{Action: biz.Drain}, biz.Done, 0)
		require.EqualValues(t, 1, f.drains.Load())
		run(biz.Control{}, biz.Rejected, 0)
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		got, _ := f.HandleControl(canceled, c)
		require.Equal(t, biz.Rejected, got)
	})
}

func TestTenantAndCertificateControls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		ctx := t.Context()
		d := f.device
		f.spec.Identity.Fingerprint = "first"
		_, old := f.online(t)
		snapshot := f.Certificates()
		require.Len(t, snapshot, 1)
		l, current := f.online(t)
		require.True(t, old.Closed())
		f.RevokeReviewedCertificate(snapshot[0])
		require.True(t, l.Ready())
		require.NoError(t, f.RevokeCertificate(ctx, d.TenantID, idgen.New(), "first", "issuer"))
		require.NoError(t, f.RevokeCertificate(ctx, d.TenantID, d.DeviceID, "other", "issuer"))
		require.True(t, l.Ready())
		f.outcome = biz.Timeout
		require.NoError(t, f.RevokeCertificate(ctx, d.TenantID, d.DeviceID, "first", "issuer"))
		synctest.Wait()
		require.True(t, current.Closed())
		require.Equal(t, biz.CertificateRevoked, l.Closing())
		require.EqualValues(t, 3, f.certificateResets.Load())
		require.EqualValues(t, 3, f.refreshes.Load())
		f.RevokeReviewedCertificate(snapshot[0])
		l, _ = f.online(t)
		f.RevokeReviewedCertificate(f.Certificates()[0])
		synctest.Wait()
		require.Equal(t, biz.CertificateRevoked, l.Closing())

		f.spec.Identity.Fingerprint = ""
		_, password := f.online(t)
		require.Empty(t, f.Certificates())
		require.NoError(t, f.RevokeCertificate(ctx, d.TenantID, d.DeviceID, "first", "issuer"))
		require.False(t, password.Closed())
		require.Error(t, f.KickTenant(ctx, d.TenantID, true))
		synctest.Wait()
		require.True(t, password.Closed())
		require.Zero(t, f.invalidations.Load())
		l, _ = f.online(t)
		c := biz.Control{Action: biz.KickTenant, TenantID: d.TenantID, Reason: string(biz.Suspended)}
		outcome, hits := f.HandleControl(ctx, c)
		require.Equal(t, biz.Done, outcome)
		require.Equal(t, 1, hits)
		require.EqualValues(t, 1, f.invalidations.Load())
		require.False(t, l.Ready())
		require.NoError(t, f.KickTenant(ctx, d.TenantID, false))
	})
}

func TestDurableNotificationOutcomes(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	revoke := func() error { return f.RevokeDevice(ctx, f.device, biz.AccessReset) }
	f.watermarkErr = errors.New("水位持久化失败")
	require.Error(t, revoke())
	require.Empty(t, f.commands)
	f.watermarkErr = nil
	require.NoError(t, revoke())
	require.Empty(t, f.commands)
	f.row = biz.Lookup{Found: true, Session: biz.Session{Node: "node-2"}}
	for _, result := range []biz.Outcome{biz.Done, biz.NotFound, biz.Timeout, biz.NoResponder, biz.Rejected} {
		f.outcome = result
		err := revoke()
		if result == biz.Done || result == biz.NotFound {
			require.NoError(t, err)
		} else {
			require.Error(t, err)
		}
		cmd := <-f.commands
		require.Equal(t, f.device.DeviceID, cmd.DeviceID)
		require.Equal(t, f.device.Revision, cmd.Revision)
		require.Equal(t, string(biz.AccessReset), cmd.Reason)
	}
	f.outcome = biz.NoResponder
	f.nodes = []string{"node-1"}
	require.NoError(t, revoke())
	f.nodeErr = errors.New("节点索引不可用")
	require.ErrorIs(t, revoke(), f.nodeErr)
	require.ErrorIs(t, f.KickTenant(ctx, f.device.TenantID, true), f.nodeErr)
}

func TestReconcileOutcomesAndRepair(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		l, w := f.online(t)
		ctx := t.Context()
		f.mismatch = true
		f.reconciled = biz.Restored
		f.clk.Advance(time.Second)
		f.round(ctx)
		require.EqualValues(t, 2, f.indexed.Load())
		good := *f.lastReconcile.Load()
		f.clk.Advance(time.Second)
		f.reconcileErr = errors.New("对账失败")
		f.round(ctx)
		require.True(t, l.Ready())
		f.reconcileErr = nil
		f.readErr = errors.New("批读失败")
		f.round(ctx)
		f.readErr = nil
		f.indexErr = errors.New("索引恢复失败")
		f.round(ctx)
		f.indexErr = nil
		require.Equal(t, good, *f.lastReconcile.Load())
		f.reconciled = biz.Revoked
		f.result = biz.DependencyUnavailable
		f.round(ctx)
		synctest.Wait()
		require.True(t, w.Closed())
		require.Equal(t, biz.Kicked, l.Closing())
		f.result = biz.Accepted
		f.reconciled = biz.Superseded
		l, w = f.online(t)
		require.Equal(t, biz.SessionTakenOver, l.Closing())
		require.True(t, w.Closed())
	})
}

func TestReviewAndRevocation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 2)
		go func() { done <- f.RunReviews(ctx) }()
		go func() { done <- f.RunReconcile(ctx) }()
		synctest.Wait()
		l, w := f.online(t)
		f.result = biz.DependencyUnavailable
		d := f.device
		f.DeviceChanged(d.ProductKey, d.DeviceName)
		synctest.Wait()
		require.True(t, l.Ready())
		require.Equal(t, time.Second, l.reviewDelay)
		f.result = biz.Accepted
		f.clk.Advance(time.Second)
		synctest.Wait()
		require.Zero(t, l.reviewDelay)
		require.True(t, l.nextReview.After(f.clk.Now().Add(260*time.Second)))
		f.device.CredentialRevision++
		f.clk.Advance(time.Second)
		f.DeviceChanged(d.ProductKey, d.DeviceName)
		synctest.Wait()
		require.True(t, w.Closed())
		require.Equal(t, biz.AccessReset, l.Closing())
		f.device = d
		l, w = f.online(t)
		w.closed.Store(true)
		f.round(ctx)
		synctest.Wait()
		require.Equal(t, biz.ConnectionLost, l.Closing())
		require.Nil(t, f.Current(d.Key))

		l, _ = f.online(t)
		f.blocked = true
		f.Hub.Blocked()
		synctest.Wait()
		require.Equal(t, biz.Kicked, l.Closing())
		f.clk.Advance(30 * time.Second)
		synctest.Wait()
		require.False(t, f.ValidLease())
		cancel()
		require.NoError(t, <-done)
		require.NoError(t, <-done)
	})
}

func TestDeviceReviewIdentity(t *testing.T) {
	f := setup(t)
	dev := f.device
	old := biz.Session{Device: dev}
	f.result = biz.AuthFailed
	reason, ok := f.checkDevice(t.Context(), old)
	require.True(t, ok)
	require.Equal(t, biz.Deleted, reason)
	f.result = biz.Accepted
	f.device.DeviceID = idgen.New()
	reason, _ = f.checkDevice(t.Context(), old)
	require.Equal(t, biz.Deleted, reason)
	f.device = dev
	f.disabled = true
	reason, _ = f.checkDevice(t.Context(), old)
	require.Equal(t, biz.Disabled, reason)
}

// 复核结果会替换认证缓存。口令会话不带密钥复核时，设备重连只能回源。
func TestReviewKeepsCachedSecret(t *testing.T) {
	f := setup(t)
	s := biz.Session{Device: f.device}
	reason, ok := f.checkDevice(t.Context(), s)
	require.True(t, ok)
	require.Empty(t, reason)
	require.False(t, f.withoutSecret.Load(), "口令会话须刷新密钥")
	s.Fingerprint = "fingerprint"
	reason, ok = f.checkDevice(t.Context(), s)
	require.True(t, ok)
	require.Empty(t, reason)
	require.True(t, f.withoutSecret.Load(), "证书会话不得取得密钥")
}

// 大量连接同时上线后，首次复核均匀铺满一个周期，之后各自保持 TTL ± 10%。
func TestReviewSpread(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		l, _ := f.online(t)
		s, now, ttl := l.Session(), f.clk.Now(), f.opts.RecheckTTL
		const connections, slots = 20000, 10
		var first [slots]int
		for i := range connections {
			s.Epoch = int64(i + 1)
			delay := f.firstReviewAt(s).Sub(now)
			require.GreaterOrEqual(t, delay, ttl/10)
			require.LessOrEqual(t, delay, ttl*11/10)
			first[min(int((delay-ttl/10)*slots/ttl), slots-1)]++
			delay = f.reviewAt(s).Sub(now)
			require.GreaterOrEqual(t, delay, ttl*9/10)
			require.LessOrEqual(t, delay, ttl*11/10)
		}
		for slot, n := range first {
			require.InDelta(t, connections/slots, n, connections/slots/5, "第 %d 段", slot)
		}
	})
}
