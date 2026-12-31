package contract

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
)

func TestQuotaSampleLimit(t *testing.T) {
	for _, limit := range []*int64{nil, new(int64(100))} {
		s := &v1.AlarmSample{
			Platform: &v1.AlarmPlatform{Source: "data", Kind: "QUOTA_NEAR_LIMIT", Scope: "QUOTA_RULES"},
			Value:    90, Limit: limit,
		}
		require.True(t, proto.Equal(s, Sample(ParseSample(s))))
	}
}
