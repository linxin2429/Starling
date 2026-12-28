package coverage

import (
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestIncidentPosition(t *testing.T) {
	t.Parallel()
	epoch := idgen.New()
	stream := "EVENTS_0"
	id := IncidentKey(epoch, stream, 1)
	require.Equal(t, id, IncidentKey(epoch, stream, 1))
	require.Equal(t, uuid.Version(7), id.Version())
	require.Equal(t, uuid.RFC4122, id.Variant())
	require.NotEqual(t, id, IncidentKey(idgen.New(), stream, 1))
	require.NotEqual(t, id, IncidentKey(epoch, "EVENTS_1", 1))
	require.NotEqual(t, id, IncidentKey(epoch, stream, 2))
	require.Equal(t, int64(1), Sequence(1))
	require.Zero(t, Sequence(math.MaxUint64))
	start := time.UnixMilli(1735000000011)
	incident := Incident{
		TenantID: idgen.New(), IncidentID: id, Sources: RawGap | MirrorGap, Start: start,
		End: start.Add(time.Millisecond), Stream: stream, Sequence: 1,
	}
	require.True(t, incident.Valid())
	incident.Path = "temp"
	require.False(t, incident.Valid())
	incident.ProductID = idgen.New()
	require.True(t, incident.Valid())
	single := incident
	single.DeviceID = idgen.New()
	require.False(t, single.Valid())
	single.Sources = StatusGap
	require.False(t, single.Valid())
	single.Path = ""
	require.True(t, single.Valid())
	single.ProductID = uuid.Nil
	require.False(t, single.Valid())
	incident.Sequence = 0
	require.False(t, incident.Valid())
	incident.Stream = ""
	require.True(t, incident.Valid())
	incident.End = incident.Start
	require.False(t, incident.Valid())
}
