package data_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
)

var testIdemKey = biz.IdempotencyKey{Tenant: "0190a6b26c1e7cc080000000000000a1", Hash: "00112233445566778899aabbccddeeff"}

func TestIdempotencyKeys(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "iot:apigw:idem:0190a6b26c1e7cc080000000000000a1:00112233445566778899aabbccddeeff",
		data.IdempotencyRecordKey(testIdemKey))
	assert.Equal(t, "idem:0190a6b26c1e7cc080000000000000a1", data.IdempotencyBudgetTenantKey(testIdemKey.Tenant))
	assert.Equal(t, "idem:all", data.IdempotencyBudgetGlobalKey)
}

// TestIdempotencyStoreUnavailable：Valkey 不可用时每个操作都返回 UNAVAILABLE（Retry-After 1）并计 state_store_errors。
func TestIdempotencyStoreUnavailable(t *testing.T) {
	t.Parallel()
	m, reg := newMetrics(t)
	s, err := data.NewIdempotencyStore(deadValkey(t), m)
	require.NoError(t, err)
	b, err := data.NewIdempotencyBudget(deadValkey(t), m, data.IdempotencyBudgetConfig{
		TenantBytes: 1 << 20, GlobalBytes: 16 << 20, TTL: time.Hour,
	})
	require.NoError(t, err)
	ctx := context.Background()
	assertUnavailable := func(err error, what string) {
		t.Helper()
		require.ErrorIs(t, err, biz.ErrStateUnavailable, what)
		e := errorx.From(err)
		assert.Equal(t, errorx.CodeUnavailable, e.Code(), what)
		assert.Equal(t, "1", e.Metadata()[biz.MetadataRetryAfterSeconds], what)
	}
	_, _, err = s.Acquire(ctx, testIdemKey, "o", "d", time.Second)
	assertUnavailable(err, "acquire")
	_, err = s.Complete(ctx, testIdemKey, "o", &biz.StoredResponse{Status: 200}, time.Hour)
	assertUnavailable(err, "complete")
	_, err = s.MarkUnknown(ctx, testIdemKey, "o", time.Hour)
	assertUnavailable(err, "unknown")
	_, err = s.Release(ctx, testIdemKey, "o")
	assertUnavailable(err, "release")
	_, err = b.Charge(ctx, testIdemKey.Tenant, 1)
	assertUnavailable(err, "charge")
	assert.Equal(t, 5.0, metricValue(t, reg, "iot_apigw_state_store_errors_total", map[string]string{"op": "write"}))
	_, _, err = b.Check(ctx, testIdemKey.Tenant)
	assertUnavailable(err, "check")
	assert.Equal(t, 1.0, metricValue(t, reg, "iot_apigw_state_store_errors_total", map[string]string{"op": "read"}))
}

func TestNewIdempotencyValkeyValidation(t *testing.T) {
	t.Parallel()
	m, _ := newMetrics(t)
	_, err := data.NewIdempotencyStore(nil, m)
	require.Error(t, err)
	_, err = data.NewIdempotencyStore(deadValkey(t), nil)
	require.Error(t, err)
	good := data.IdempotencyBudgetConfig{TenantBytes: 1 << 20, GlobalBytes: 16 << 20, TTL: time.Hour}
	_, err = data.NewIdempotencyBudget(nil, m, good)
	require.Error(t, err)
	bad := good
	bad.TenantBytes = 1023 // 不足 1 KiB
	_, err = data.NewIdempotencyBudget(deadValkey(t), m, bad)
	require.Error(t, err)
	bad = good
	bad.TTL = 0
	_, err = data.NewIdempotencyBudget(deadValkey(t), m, bad)
	require.Error(t, err)
}
