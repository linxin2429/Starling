package biz_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

var deviceID2 = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000d2")

func TestResetDeviceSecret(t *testing.T) {
	t.Parallel()
	e := newDeviceEnv(t)
	e.secrets.EXPECT().Generate().Return("new-secret")
	e.secrets.EXPECT().Seal(gomock.Any(), testTenant, deviceID, "new-secret").Return(sealedSecret, nil)
	cur := device(deviceID, uuid.Nil, testUser)
	e.expectLocked(cur)
	e.devices.EXPECT().UpdateSecret(gomock.Any(), testTenant, deviceID, sealedSecret).DoAndReturn(
		func(context.Context, uuid.UUID, uuid.UUID, biz.SealedSecret) (*biz.Device, error) {
			out := cur.Clone()
			out.Revision, out.CredentialRevision = 4, 2
			return out, nil
		})
	var events []biz.Event
	e.captureEvents(&events)
	var audits []biz.AuditEntry
	e.captureAudit(&audits)
	appCtx := as(&principal.Principal{
		Type: principal.TypeApp, ID: "a1", TenantID: testTenant.String(),
		DataScope: principal.ScopeAll,
	})
	out, err := e.uc.ResetSecret(appCtx, testTenant, deviceID, 3)
	require.NoError(t, err)
	assert.Equal(t, "new-secret", out.Secret)
	assert.Equal(t, int64(2), out.Device.CredentialRevision)
	assert.Equal(t, []int{1}, e.secret.calls, "密钥限额扣减 1 台")
	assert.Equal(t, []string{"biz.DeviceChanged", "biz.DeviceAccessRevoked"}, payloads(events))
	changed, ok := events[0].Payload.(biz.DeviceChanged)
	require.True(t, ok)
	assert.Equal(t, biz.ChangeSecretReset, changed.Change)
	assert.Equal(t, int64(2), changed.CredentialRevision)
	revoked, ok := events[1].Payload.(biz.DeviceAccessRevoked)
	require.True(t, ok)
	assert.Equal(t, biz.RevokeCredentialReset, revoked.Reason)
	assert.Equal(t, []string{"device.secret_reset"}, actions(audits))
	assert.Equal(t, &biz.DeviceSecretAudit{CredentialRevision: 1}, audits[0].Old)
	assert.Equal(t, &biz.DeviceSecretAudit{CredentialRevision: 2}, audits[0].New)
	assert.Equal(t, map[string]int{"secret:reset": 1}, e.metrics.counts)
}

// TestResetDeviceSecretFailures 覆盖重置的失败路径：限额在任何加密与写入之前判定；加密失败（KMS 不可用）返回 UNAVAILABLE
// 且没有事务；事件发布失败时整体返回错误，不返回新值明文，也不计数。
func TestResetDeviceSecretFailures(t *testing.T) {
	t.Parallel()
	t.Run("rate_limited", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.secret.err = biz.RateLimited(0)
		_, err := e.uc.ResetSecret(adminCtx(), testTenant, deviceID, 0)
		assert.Equal(t, errorx.ReasonRateLimited, reasonOf(err))
		assert.Empty(t, e.txCalls, "在任何加密与写入之前判定")
	})
	t.Run("seal_failure", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.secrets.EXPECT().Generate().Return("new-secret")
		e.secrets.EXPECT().Seal(gomock.Any(), testTenant, deviceID, "new-secret").Return(biz.SealedSecret{}, errBoom)
		out, err := e.uc.ResetSecret(adminCtx(), testTenant, deviceID, 0)
		require.ErrorIs(t, err, errBoom)
		assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err), "KMS 不可用返回 UNAVAILABLE（第 13 节）")
		assert.Nil(t, out)
		assert.Empty(t, e.txCalls, "没有覆盖密文")
		assert.Empty(t, e.metrics.counts)
	})
	t.Run("publish_failure", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.secrets.EXPECT().Generate().Return("new-secret")
		e.secrets.EXPECT().Seal(gomock.Any(), testTenant, deviceID, "new-secret").Return(sealedSecret, nil)
		cur := device(deviceID, uuid.Nil, testUser)
		e.expectLocked(cur)
		e.devices.EXPECT().UpdateSecret(gomock.Any(), testTenant, deviceID, sealedSecret).DoAndReturn(
			func(context.Context, uuid.UUID, uuid.UUID, biz.SealedSecret) (*biz.Device, error) {
				out := cur.Clone()
				out.CredentialRevision = 2
				return out, nil
			})
		e.events.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(errBoom)
		out, err := e.uc.ResetSecret(adminCtx(), testTenant, deviceID, 0)
		require.ErrorIs(t, err, errBoom, "事务回滚，旧密文不变")
		assert.Nil(t, out, "不返回新值明文")
		assert.Empty(t, e.metrics.counts)
	})
}

// expectSecrets 期望只读事务读取密文，返回 records。
func (e *deviceEnv) expectSecrets(ids []uuid.UUID, records ...biz.DeviceSecretRecord) {
	e.devices.EXPECT().GetSecrets(gomock.Any(), testTenant, ids).Return(records, nil)
}

func record(d *biz.Device) biz.DeviceSecretRecord {
	return biz.DeviceSecretRecord{Device: d, Sealed: biz.SealedSecret{Cipher: []byte(d.ID.String()), KeyVersion: 1}}
}

func TestBatchRevealDeviceSecrets(t *testing.T) {
	t.Parallel()
	e := newDeviceEnv(t)
	d1, d2 := device(deviceID, uuid.Nil, testUser), device(deviceID2, uuid.Nil, testUser)
	e.expectSecrets([]uuid.UUID{deviceID2, deviceID}, record(d1), record(d2))
	e.secrets.EXPECT().Open(gomock.Any(), testTenant, gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _, id uuid.UUID, _ biz.SealedSecret) (string, error) {
			return "secret-" + id.String(), nil
		}).
		Times(2)
	var audits []biz.AuditEntry
	e.captureAudit(&audits)
	out, err := e.uc.BatchRevealSecrets(userCtx(principal.ScopeSelf), testTenant, []uuid.UUID{deviceID2, deviceID})
	require.NoError(t, err)
	require.Len(t, out, 2)
	assert.Equal(t, deviceID2, out[0].Device.ID, "按请求顺序")
	assert.Equal(t, "secret-"+deviceID2.String(), out[0].Secret)
	assert.Equal(t, []string{"device.secret_revealed", "device.secret_revealed"}, actions(audits), "每台一条审计")
	assert.Equal(t, &biz.DeviceSecretAudit{CredentialRevision: 1}, audits[0].New)
	assert.Equal(t, []int{1}, e.batch.calls, "按请求次数限流")
	assert.Equal(t, []int{2}, e.secret.calls, "密钥限额按台数扣减")
	assert.Equal(t, []string{"ro", "tx"}, e.txCalls, "先只读读取，解密后再提交审计")
	assert.Equal(t, map[string]int{"secret:reveal": 2}, e.metrics.counts)
}

// TestRevealDeviceSecretRejected 覆盖第 6.3 节的单测：应用主体与平台管理员代租户查看被拒；批量中有一个不可见的设备时整体
// 返回 DEVICE_NOT_FOUND 且没有审计；解密失败时没有审计；审计写入失败时不返回明文。
func TestRevealDeviceSecretRejected(t *testing.T) {
	t.Parallel()
	appCtx := as(&principal.Principal{
		Type: principal.TypeApp, ID: "a1", TenantID: testTenant.String(),
		DataScope: principal.ScopeAll,
	})
	delegated := as(&principal.Principal{
		Type: principal.TypeUser, ID: "p1", TenantID: testTenant.String(),
		HomeTenantID: biz.PlatformTenantID.String(), PlatformAdmin: true, DataScope: principal.ScopeAll,
	})
	for name, ctx := range map[string]context.Context{"app": appCtx, "delegated": delegated} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newDeviceEnv(t)
			_, err := e.uc.RevealSecret(ctx, testTenant, deviceID)
			assert.Equal(t, errorx.ReasonPermissionDenied, reasonOf(err))
			_, err = e.uc.BatchRevealSecrets(ctx, testTenant, []uuid.UUID{deviceID})
			assert.Equal(t, errorx.ReasonPermissionDenied, reasonOf(err))
			assert.Empty(t, e.secret.calls)
			assert.Empty(t, e.txCalls)
		})
	}
	t.Run("one_invisible", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.expectSecrets([]uuid.UUID{deviceID, deviceID2},
			record(device(deviceID, uuid.Nil, testUser)), record(device(deviceID2, uuid.Nil, otherUser)))
		_, err := e.uc.BatchRevealSecrets(userCtx(principal.ScopeSelf), testTenant, []uuid.UUID{deviceID, deviceID2})
		assert.Equal(t, "DEVICE_NOT_FOUND", reasonOf(err))
		var xe *errorx.Error
		require.ErrorAs(t, err, &xe)
		assert.Equal(t, "devices/"+deviceID2.String(), xe.Metadata()["device"])
	})
	t.Run("missing", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.expectSecrets([]uuid.UUID{deviceID})
		_, err := e.uc.RevealSecret(adminCtx(), testTenant, deviceID)
		assert.Equal(t, "DEVICE_NOT_FOUND", reasonOf(err))
	})
	t.Run("decrypt_failure_writes_no_audit", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.expectSecrets([]uuid.UUID{deviceID}, record(device(deviceID, uuid.Nil, testUser)))
		e.secrets.EXPECT().Open(gomock.Any(), testTenant, deviceID, gomock.Any()).Return("", errBoom)
		secret, err := e.uc.RevealSecret(adminCtx(), testTenant, deviceID)
		assert.Equal(t, errorx.ReasonUnavailable, reasonOf(err))
		assert.Empty(t, secret)
		assert.Equal(t, []string{"ro"}, e.txCalls, "没有审计事务")
	})
	t.Run("audit_failure_returns_no_plaintext", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.expectSecrets([]uuid.UUID{deviceID}, record(device(deviceID, uuid.Nil, testUser)))
		e.secrets.EXPECT().Open(gomock.Any(), testTenant, deviceID, gomock.Any()).Return("plain", nil)
		e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(errBoom)
		secret, err := e.uc.RevealSecret(adminCtx(), testTenant, deviceID)
		assert.Equal(t, errorx.ReasonUnavailable, reasonOf(err))
		assert.Empty(t, secret)
		assert.Empty(t, e.metrics.counts)
	})
	t.Run("rate_limited_by_device_count", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.secret.err = biz.RateLimited(0)
		_, err := e.uc.BatchRevealSecrets(adminCtx(), testTenant, []uuid.UUID{deviceID, deviceID2})
		assert.Equal(t, errorx.ReasonRateLimited, reasonOf(err))
		assert.Equal(t, []int{2}, e.secret.calls)
		assert.Empty(t, e.txCalls)
	})
	t.Run("batch_rate_limited", func(t *testing.T) {
		t.Parallel()
		e := newDeviceEnv(t)
		e.batch.err = biz.RateLimited(0)
		// 没有设置 GetSecrets 与 Open 的期望：调用即失败（在读取与解密之前判定）。
		out, err := e.uc.BatchRevealSecrets(adminCtx(), testTenant, []uuid.UUID{deviceID, deviceID2})
		assert.Equal(t, errorx.ReasonRateLimited, reasonOf(err))
		assert.Nil(t, out)
		assert.Equal(t, []int{1}, e.batch.calls)
		assert.Empty(t, e.secret.calls, "不扣减密钥限额")
		assert.Empty(t, e.txCalls)
	})
}
