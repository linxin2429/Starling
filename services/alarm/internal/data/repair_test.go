package data

import (
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

func TestPublishEvidence(t *testing.T) {
	id := idgen.New()
	accepted := mq.PublishResult{ID: id, Ack: mq.PubAck{Stream: mq.StreamNotify, Sequence: 42}}
	for _, test := range []struct {
		out  []mq.PublishResult
		want error
	}{
		{nil, biz.ErrUnavailable},
		{[]mq.PublishResult{accepted, accepted}, biz.ErrUnavailable},
		{[]mq.PublishResult{{Err: context.DeadlineExceeded}}, context.DeadlineExceeded},
		{[]mq.PublishResult{{ID: idgen.New(), Ack: accepted.Ack}}, biz.ErrHistory},
		{[]mq.PublishResult{{ID: id, Ack: mq.PubAck{Stream: "other", Sequence: 42}}}, biz.ErrHistory},
		{[]mq.PublishResult{{ID: id, Ack: mq.PubAck{Stream: mq.StreamNotify}}}, biz.ErrHistory},
		{[]mq.PublishResult{{ID: id, Ack: mq.PubAck{Stream: mq.StreamNotify, Sequence: math.MaxUint64}}}, biz.ErrHistory},
	} {
		_, err := checkedAck(test.out, id.String())
		require.ErrorIs(t, err, test.want)
	}
	seq, err := checkedAck([]mq.PublishResult{accepted}, id.String())
	require.NoError(t, err)
	require.Equal(t, int64(42), seq)
	require.ErrorIs(t, MissingMessage(t.Context(), nil, biz.Repair{}), biz.ErrDenied)
}
