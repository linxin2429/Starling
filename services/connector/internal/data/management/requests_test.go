package management

import (
	"encoding/json/v2"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admin"
)

func TestRejectDamagedReplay(t *testing.T) {
	t.Parallel()
	r := admin.Request{TenantID: idgen.New(), DeviceID: idgen.New(), RequestID: uuid.New(), Owner: idgen.New()}
	for _, alter := range []func(*admin.Session){
		func(s *admin.Session) { s.TenantID = idgen.New() },
		func(s *admin.Session) { s.DeviceID = idgen.New() },
		func(s *admin.Session) { s.Epoch = 0 },
		func(s *admin.Session) { s.ConnectionID = "" },
	} {
		record := pendingRecord(r)
		session := admin.Session{TenantID: r.TenantID, DeviceID: r.DeviceID, Epoch: 1, ConnectionID: "connection1"}
		alter(&session)
		record.Result = &admin.Result{Session: session}
		wire, err := json.Marshal(record)
		require.NoError(t, err)
		_, err = decodeRequest(string(wire), record.Digest, r)
		require.ErrorIs(t, err, admin.ErrUnavailable)
	}
}
