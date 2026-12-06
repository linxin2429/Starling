package server

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
)

func TestDEKPoolConfig(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		minConns int32
		maxConns int32
	}{
		{name: "default", minConns: 0, maxConns: 20},
		{name: "min_below_dek_max", minConns: 2, maxConns: 20},
		{name: "min_above_dek_max", minConns: 5, maxConns: 20},
		{name: "min_equals_business_max", minConns: 20, maxConns: 20},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			business := db.DefaultConfig("product")
			business.DSN = "postgres://product_app@localhost:5432/iot_product"
			business.MinConns = tt.minConns
			business.MaxConns = tt.maxConns
			require.NoError(t, business.Validate())

			got := dekPoolConfig(business)
			require.NoError(t, got.Validate())
			assert.Equal(t, int32(dekPoolMaxConns), got.MaxConns)
			assert.Zero(t, got.MinConns)
			// 其余设置沿用业务池，且不改动业务池配置
			assert.Equal(t, business.DSN, got.DSN)
			assert.Equal(t, business.StatementTimeout, got.StatementTimeout)
			assert.Equal(t, tt.minConns, business.MinConns)
			assert.Equal(t, tt.maxConns, business.MaxConns)
		})
	}
}
