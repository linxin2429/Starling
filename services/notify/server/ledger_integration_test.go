//go:build integration

package server

import (
	"context"
	"crypto/rand"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"gorm.io/gorm"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

type denialState struct {
	FingerprintVersion                   int64
	AddressHMAC, NextHMAC, AddressCipher []byte
}

func (f *flow) transaction(t *testing.T, tenant uuid.UUID, fn func(*gorm.DB) error) {
	t.Helper()
	requireOK(t, f.store.Tx(t.Context(), tenant, func(ctx context.Context) error {
		return fn(f.business.Conn(ctx))
	}))
}

func (f *flow) denial(t *testing.T) denialState {
	t.Helper()
	var row denialState
	f.transaction(t, f.tenant, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT fingerprint_version,address_hmac,next_hmac,address_cipher
 FROM notify_denial WHERE tenant_id=?`, f.tenant).Scan(&row).Error
	})
	return row
}

func privacyFlow(t *testing.T, f *flow) {
	ctx := user(t.Context(), f.tenant, f.owner)
	f.smtp(t)
	p := f.verifyOwner(t)
	proof, err := f.store.Proof(ctx, biz.Actor{TenantID: f.tenant, UserID: f.owner}, "EMAIL")
	requireOK(t, err)
	p, err = f.subscribe(ctx, p, true)
	requireOK(t, err)
	_, err = f.subscribe(ctx, p, false)
	requireOK(t, err)
	before := f.denial(t)
	require.Equal(t, int64(1), before.FingerprintVersion)
	require.NotEqual(t, proof.AddressHash, before.AddressHMAC)
	require.NotEqual(t, before.AddressHMAC, before.NextHMAC)
	require.NotEmpty(t, before.AddressCipher)
	f.clock.Advance(11 * time.Second)
	_, err = f.RequestMyAddressVerification(ctx, &v1.RequestMyAddressVerificationRequest{
		Name: p.GetName(), AddressType: v1.AddressType_ADDRESS_TYPE_EMAIL, RequestId: uuid.NewString(),
	})
	require.ErrorIs(t, err, biz.ErrRate)
	f.rollKey(t)
	f.clock.Advance(31 * 24 * time.Hour)
	requireOK(t, f.system.Reconcile(t.Context()))
	after := f.denial(t)
	require.Equal(t, int64(2), after.FingerprintVersion)
	require.Equal(t, before.NextHMAC, after.AddressHMAC)
	require.NotEqual(t, before.NextHMAC, after.NextHMAC)
	blocked, err := f.store.Denied(ctx, f.tenant, "email", proof.AddressHash)
	requireOK(t, err)
	require.True(t, blocked)
	p = f.verifyOwner(t)
	_, err = f.subscribe(ctx, p, true)
	requireOK(t, err)
	require.Empty(t, f.denial(t).AddressCipher)
}

func (f *flow) rollKey(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	old := f.activationKey
	newKey := rand.Text() + rand.Text()
	original, err := f.store.LoadPrivacyKey(ctx, old, "")
	requireOK(t, err)
	for _, keys := range [][2]string{{"", ""}, {newKey, ""}, {newKey, newKey}, {
		newKey,
		rand.Text() + rand.Text(),
	}} {
		_, err = f.store.LoadPrivacyKey(ctx, keys[0], keys[1])
		require.Error(t, err)
	}
	changed, err := f.store.LoadPrivacyKey(ctx, newKey, old)
	requireOK(t, err)
	require.Equal(t, original, changed)
	restarted, err := f.store.LoadPrivacyKey(ctx, newKey, "")
	requireOK(t, err)
	require.Equal(t, original, restarted)
	_, err = f.store.LoadPrivacyKey(ctx, old, "")
	require.Error(t, err)
}

func ledgerFlow(t *testing.T, f *flow) {
	route := f.route(t, f.channel(t), f.template(t))
	f.checkIsolation(t, route)
	f.accept(t, f.request(route))
	first := f.raceForLease(t)
	require.Equal(t, "resolve", first.Kind)
	f.clock.Advance(31 * time.Second)
	resumed := f.raceForLease(t)
	require.Equal(t, first.ID, resumed.ID)
	require.Greater(t, resumed.Generation, first.Generation)
	require.ErrorIs(t, f.system.Process(t.Context(), first), biz.ErrConflict)
	requireOK(t, f.system.Process(t.Context(), resumed))
	require.ErrorIs(t, f.system.Process(t.Context(), resumed), biz.ErrConflict)
	requireOK(t, f.system.Reconcile(t.Context()))
	var sli string
	f.transaction(t, f.tenant, func(tx *gorm.DB) error {
		return tx.Raw("SELECT sli_result FROM notification_delivery WHERE tenant_id=?",
			f.tenant).Scan(&sli).Error
	})
	require.Equal(t, "bad", sli)
	f.drain(t, 1)
	require.Len(t, f.hints, 1)
	f.drain(t, 0)
	f.clock.Advance(75 * time.Hour)
	f.inspectDaily(t)
}

func (f *flow) checkIsolation(t *testing.T, r *v1.NotificationRoute) {
	t.Helper()
	other := idgen.New()
	ctx := t.Context()
	_, err := f.GetNotificationRoute(user(ctx, other, f.owner), &v1.GetNotificationRouteRequest{Name: r.GetName()})
	require.ErrorIs(t, err, biz.ErrNotFound)
	f.transaction(t, other, func(tx *gorm.DB) error {
		var count int
		if err := tx.Raw("SELECT count(*) FROM notify_resource WHERE tenant_id=?",
			f.tenant).Scan(&count).Error; err != nil {
			return err
		}
		if count != 0 {
			return biz.ErrIntegrity
		}
		return nil
	})
	err = f.store.Tx(db.AsPlatform(ctx), f.tenant, func(context.Context) error { return nil })
	require.ErrorIs(t, err, db.ErrInvalidTenant)
	err = f.store.Tx(db.WithTenant(ctx, other.String()), f.tenant, func(context.Context) error { return nil })
	require.ErrorIs(t, err, db.ErrTenantMismatch)
	for _, denied := range []string{"notify_privacy", "notify_revision", "notify_work", "notify_verification"} {
		err = f.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
			var count int64
			return f.platform.Conn(ctx).Table(denied).Count(&count).Error
		})
		require.Error(t, err)
	}
}

func (f *flow) raceForLease(t *testing.T) biz.Work {
	t.Helper()
	var results [2][]biz.Work
	group, ctx := errgroup.WithContext(t.Context())
	for i := range results {
		group.Go(func() error {
			var err error
			results[i], err = f.system.Claim(ctx, 1)
			return err
		})
	}
	require.NoError(t, group.Wait())
	all := slices.Concat(results[0], results[1])
	require.Len(t, all, 1)
	return all[0]
}

func (f *flow) inspectDaily(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	mid := idgen.New()
	at := f.clock.Now().Truncate(24 * time.Hour).Add(135 * time.Minute)
	for range 2 {
		requireOK(t, f.system.OrphanCheck(ctx, mid, at))
	}
	requireOK(t, f.system.OrphanCheck(ctx, idgen.New(), at))
	for range 2 {
		requireOK(t, f.system.Reconcile(ctx))
	}
	platform := uuid.MustParse(audit.PlatformTenantID)
	var checks struct{ Total, Completed, Gaps int }
	f.transaction(t, platform, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT count(*) AS total,count(finished_at) AS completed,max(gap_days) AS gaps
 FROM notify_check WHERE tenant_id=?`, platform).Scan(&checks).Error
	})
	require.Equal(t, 2, checks.Total)
	require.Equal(t, 2, checks.Completed)
	require.Positive(t, checks.Gaps)
}

// 旧租户即使累计处理过许多任务，新租户进入后仍轮流领取，每轮每个租户至多 16 项。
func fairnessFlow(t *testing.T, f *flow) {
	route := f.route(t, f.channel(t), f.template(t))
	old, recent := f.tenant, idgen.New()
	for range 18 {
		f.accept(t, f.request(route))
	}
	f.transaction(t, old, func(tx *gorm.DB) error {
		return tx.Exec("UPDATE notify_due SET turn=10000,shard=63 WHERE tenant_id=?", old).Error
	})
	// 两租户只接管候选。此处不向第二租户授予路由使用权，也不执行解析和派发。
	f.tenant = recent
	for range 2 {
		f.accept(t, f.request(route))
	}
	f.tenant = old
	for _, tenant := range []uuid.UUID{recent, old} {
		one, err := f.system.Claim(t.Context(), 1)
		require.NoError(t, err)
		require.Len(t, one, 1)
		require.Equal(t, tenant, one[0].TenantID)
	}
	var shard int
	f.transaction(t, old, func(tx *gorm.DB) error {
		return tx.Raw("SELECT shard FROM notify_due WHERE tenant_id=?", old).Scan(&shard).Error
	})
	require.Less(t, shard, 32)
	for _, want := range []int{17, 1, 0} {
		items, err := f.system.Claim(t.Context(), 64)
		require.NoError(t, err)
		require.Len(t, items, want)
	}
}
