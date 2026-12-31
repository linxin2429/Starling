package biz

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/quota"
)

func TestCheckQuota(t *testing.T) {
	for _, key := range []string{quota.RulesPerTenant, quota.SubscriptionsPerTenant} {
		require.NoError(t, CheckQuota(key, 0, 1))
		require.NoError(t, CheckQuota(key, quota.MaxLimit-1, quota.MaxLimit))
		for _, limit := range []int64{0, -1} {
			err := CheckQuota(key, 0, limit)
			require.Equal(t, errorx.ReasonUnavailable, errorx.ReasonOf(err))
		}
		for _, used := range []int64{123, 124} {
			err := CheckQuota(key, used, 123)
			require.Equal(t, errorx.ReasonQuotaExceeded, errorx.ReasonOf(err))
			require.Equal(t, errorx.CodeResourceExhausted, errorx.CodeOf(err))
			require.Equal(t, map[string]string{"quota": key, "limit": "123"}, errorx.From(err).Metadata())
		}
	}
}
