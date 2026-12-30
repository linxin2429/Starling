package biz

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/tsl"
)

func TestBatchEmptyStruct(t *testing.T) {
	t.Parallel()
	p := sampleProduct(t)
	for _, tc := range []struct {
		name, first, last, want string
		offset                  time.Duration
	}{
		{"empty", `{}`, `{}`, `{}`, 0},
		{"empty_submillisecond", `{}`, `{}`, `{}`, 500 * time.Microsecond},
		{"empty_first", `{}`, `{"phase":1}`, `{"phase":1}`, 500 * time.Microsecond},
		{"empty_last", `{"phase":1}`, `{}`, `{"phase":1}`, 500 * time.Microsecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := fmt.Sprintf(`{"id":1,"params":{"properties":{"meter":[
				{"time":1700000000000,"value":%s},{"time":1700000300001,"value":%s}]}}}`, tc.first, tc.last)
			e := sampleEnv(p, "thing/batch/post", body)
			e.ReceiveTime = e.ReceiveTime.Add(tc.offset)
			v := evaluate(e, p)
			require.Equal(t, alink.CodeOK, v.code)
			require.Empty(t, v.dropped)
			require.Len(t, v.events, 1)
			require.Len(t, v.events[0].Points, 1)
			require.Equal(t, tc.want, string(v.events[0].Points[0].Value.JSON))
		})
	}
}

func TestBatchCorrectedMillisecond(t *testing.T) {
	t.Parallel()
	p := sampleProduct(t)
	for _, tc := range []struct {
		name, properties string
		corrected        bool
	}{
		{
			"corrected_last",
			`"active":[{"value":true,"time":1700000000000}],
			"power":[{"value":1,"time":1700000000000},{"value":3,"time":1700000000001},{"value":2,"time":1700000300001}]`,
			true,
		},
		{
			"corrected_first",
			`"power":[{"value":1,"time":1700000300001},{"value":3,"time":1700000000001},{"value":2,"time":1700000000000}],
			"active":[{"value":true,"time":1700000000000}]`,
			true,
		},
		{
			"distinct_properties",
			`"power":[{"value":2,"time":1700000000000},{"value":3,"time":1700000000001}],
			"active":[{"value":true,"time":1700000300001}]`,
			true,
		},
		{
			"explicit_only",
			`"power":[{"value":2,"time":1700000000000},{"value":3,"time":1700000000001}],
			"active":[{"value":true,"time":1700000000000}]`,
			false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := sampleEnv(p, "thing/batch/post", `{"id":1,"params":{"properties":{`+tc.properties+`}}}`)
			e.ReceiveTime = e.ReceiveTime.Add(500 * time.Microsecond)
			v := evaluate(e, p)
			require.Equal(t, alink.CodeOK, v.code)
			require.Empty(t, v.dropped)
			require.Len(t, v.events, 2)
			first, next := v.events[0], v.events[1]
			firstAt := time.UnixMilli(1700000000000).UTC()
			if tc.corrected {
				firstAt = e.ReceiveTime
			}
			require.Equal(t, e.MID, first.MID)
			require.Equal(t, e.ReceiveTime, first.ReceiveTime)
			require.Equal(t, firstAt, first.EventTime)
			require.Equal(t, tc.corrected, first.Corrected)
			require.False(t, first.Backfill)
			require.ElementsMatch(t, []Point{
				{Identifier: "power", Time: firstAt, Value: tsl.Value{Type: tsl.TypeInt, Int: 2}, RuleEligible: true},
				{Identifier: "active", Time: firstAt, Value: tsl.Value{Type: tsl.TypeBool, Bool: true}, RuleEligible: true},
			}, first.Points)

			// 相邻毫秒仍是未来点，不能被校正或取得实时资格。
			at := time.UnixMilli(1700000000001).UTC()
			require.Equal(t, idgen.Derive(e.MID, 1), next.MID)
			require.Equal(t, e.ReceiveTime, next.ReceiveTime)
			require.Equal(t, at, next.EventTime)
			require.False(t, next.Corrected)
			require.False(t, next.Backfill)
			require.Equal(t, []Point{{Identifier: "power", Time: at, Value: tsl.Value{Type: tsl.TypeInt, Int: 3}}}, next.Points)
		})
	}
}
