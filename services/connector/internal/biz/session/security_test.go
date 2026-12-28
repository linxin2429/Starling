package session

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

type connectionSamples struct {
	openID, closedID uuid.UUID
	start, end       time.Time
	reasons          []biz.Reason
}

func (s *connectionSamples) Open(id uuid.UUID, at time.Time) {
	s.openID, s.start = id, at
}

func (s *connectionSamples) Close(id uuid.UUID, _, end time.Time, reason biz.Reason) {
	s.closedID, s.end = id, end
	s.reasons = append(s.reasons, reason)
}

func TestSecuritySessionHooks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		s := &connectionSamples{}
		f.Security = s
		l, _ := f.online(t)
		require.Equal(t, f.device.TenantID, s.openID)
		f.clk.Advance(5 * time.Second)
		l.Closed(biz.ConnectionLost, false, 0)
		l.Closed(biz.ConnectionLost, false, 0)
		require.Equal(t, s.openID, s.closedID)
		require.Equal(t, 5*time.Second, s.end.Sub(s.start))
		require.Equal(t, []biz.Reason{biz.ConnectionLost}, s.reasons)
	})
}
