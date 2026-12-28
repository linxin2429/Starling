package biz_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/device/internal/biz"
)

type scopeRecorder struct {
	tenants []uuid.UUID
	batches [][]biz.ScopeDelta
	err     error
}

func (s *scopeRecorder) AppendScope(_ context.Context, tenantID uuid.UUID, changes []biz.ScopeDelta) error {
	s.tenants = append(s.tenants, tenantID)
	s.batches = append(s.batches, changes)
	return s.err
}

func TestScopeDeviceMutation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, field string
		fail        bool
	}{
		{"display_name", biz.FieldDisplayName, false},
		{"location", biz.FieldLocation, false},
		{"journal_error", biz.FieldDisplayName, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newDeviceEnv(t)
			j := &scopeRecorder{}
			e.rebuild(func(d *biz.DeviceDeps) { d.Journal = j })
			cur := device(deviceID, deptA, testUser)
			cur.Tags = map[string]string{"room": "west"}
			e.expectLocked(cur)
			var written *biz.Device
			e.expectUpdated(&written)
			if tc.fail {
				j.err = biz.ErrUnavailable
			} else {
				e.captureAudit(new([]biz.AuditEntry))
			}
			out, err := e.uc.Update(adminCtx(), biz.UpdateDeviceInput{
				TenantID: testTenant, ID: deviceID, Fields: []string{tc.field},
				Values: biz.DeviceSettings{DisplayName: "新", Location: &biz.Location{CoordinateSystem: biz.CoordWGS84}},
			})
			if tc.fail {
				require.ErrorIs(t, err, biz.ErrUnavailable)
				assert.Nil(t, out)
			} else {
				require.NoError(t, err)
			}
			if tc.field == biz.FieldLocation {
				require.Empty(t, j.batches)
				return
			}
			require.Equal(t, []uuid.UUID{testTenant}, j.tenants)
			require.Len(t, j.batches[0], 1)
			d := j.batches[0][0]
			assert.Equal(t, cur.DisplayName, d.Before.Device.DisplayName)
			assert.Equal(t, "新", d.After.Device.DisplayName)
			assert.Equal(t, cur.Revision+1, d.After.Device.Revision)
			cur.Tags["room"] = "east"
			assert.Equal(t, "west", d.Before.Device.Tags["room"])
		})
	}
}
