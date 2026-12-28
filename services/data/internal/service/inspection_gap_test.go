package service

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
)

func TestInspectionStatusDevice(t *testing.T) {
	t.Parallel()
	d := ingest.Device{TenantID: idgen.New(), ProductID: idgen.New(), DeviceID: idgen.New()}
	for _, tc := range []struct {
		name                  string
		mask                  int
		tenant, product, want uuid.UUID
		invalid               error
		unproven              bool
	}{
		{"device", coverage.StatusGap, d.TenantID, d.ProductID, d.DeviceID, nil, false},
		{"invalid", coverage.StatusGap, d.TenantID, d.ProductID, uuid.Nil, ingest.ErrInvalid, false},
		{"unproven", coverage.StatusGap, d.TenantID, d.ProductID, uuid.Nil, nil, true},
		{"product", coverage.StatusGap, d.TenantID, idgen.New(), uuid.Nil, nil, false},
		{"tenant", coverage.StatusGap, idgen.New(), d.ProductID, uuid.Nil, nil, false},
		{"missing", coverage.StatusGap, d.TenantID, uuid.Nil, uuid.Nil, nil, false},
		{"all", coverage.RawGap | coverage.StatusGap, d.TenantID, d.ProductID, uuid.Nil, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &ingest.Message{Device: d, Invalid: tc.invalid, Unproven: tc.unproven}
			require.Equal(t, tc.want, statusGapDevice(m, tc.mask, tc.tenant, tc.product))
		})
	}
}
