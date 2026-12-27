package data

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

func TestMinimumFireTime(t *testing.T) {
	registered := time.Unix(1700000000, 0)
	builder := mq.NewBuilder("scheduler", clock.NewFake(registered), idgen.V7{})
	ev := timerEvent(&biz.Timer{
		FireID: idgen.New(), TenantID: idgen.New(), Owner: "processor", Key: biz.Key{Kind: "debounce", Name: "key"},
		FireAt: time.Time{}, ScheduledAt: registered,
	})
	msg, err := builder.Build(t.Context(), &ev)
	require.NoError(t, err)
	require.Equal(t, "0001-01-01T00:00:00.000Z", msg.Header.Get(mq.HeaderTime))
	var fired eventv1.TimerFired
	require.NoError(t, proto.Unmarshal(msg.Data, &fired))
	require.True(t, fired.GetFireTime().AsTime().IsZero())
}
