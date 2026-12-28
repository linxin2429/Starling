package usage_test

import (
	"math"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/usage"
)

const (
	tenantA = "0190f3c2-7a4b-7c3d-8e5f-0123456789ab"
	tenantB = "0190f3c2-7a4b-7c3d-8e5f-0123456789ac"
)

func TestUsageKeys(t *testing.T) {
	t.Parallel()
	id := uuid.MustParse(tenantA)
	zero := time.Date(2027, 1, 1, 5, 30, 0, 0, time.FixedZone("UTC+5:30", 19800))
	node := usage.ConnectionKey(id)
	prev := usage.DailyKey(id, zero.Add(-time.Millisecond))
	next := usage.DailyKey(id, zero)
	require.Equal(t, "iot:node:conn:{0190f3c27a4b7c3d8e5f0123456789ab}", node)
	require.Equal(t, "iot:proc:quota:{0190f3c27a4b7c3d8e5f0123456789ab}:20261231", prev)
	require.Equal(t, "iot:proc:quota:{0190f3c27a4b7c3d8e5f0123456789ab}:20270101", next)
	require.Equal(t, cache.Slot(prev), cache.Slot(next))
	require.Equal(t, cache.Slot(node), cache.Slot(next))
}

func TestUsageCodecs(t *testing.T) {
	t.Parallel()
	c := usage.Connection{Count: 32, ExpiresMS: 1_000_000_000_000}
	raw, err := c.Encode()
	require.NoError(t, err)
	require.Equal(t, "32:1000000000000", raw)
	conn, err := usage.DecodeConnection(raw)
	require.NoError(t, err)
	require.Equal(t, c, conn)
	for _, bad := range []string{"", "0:42", "0:0", "1:0", "-1:3", "2:-1", "3:+5", "1:02", "1:2:3", "1234:", "x:4", "1:9223372036854775808", strings.Repeat("0", 80)} {
		_, err = usage.DecodeConnection(bad)
		require.Error(t, err, bad)
	}
	_, err = usage.Connection{}.Encode()
	require.Error(t, err)
	for _, d := range []usage.Daily{{}, {Messages: 1, Bytes: 3, Points: 5, Rejected: 9}, {Messages: math.MaxInt64, Bytes: math.MaxInt64, Points: math.MaxInt64, Rejected: math.MaxInt64}} {
		text, err := d.Encode()
		require.NoError(t, err)
		round, err := usage.DecodeDaily(text)
		require.NoError(t, err)
		require.Equal(t, d, round)
	}
	for _, bad := range []string{"", "1:2:3", "1:2:3:", ":2:3:4", "1:2:3:4:5", "-1:0:0:0", "0:0:0:-1", "01:1:1:1", "0:0:1.5:0", "0:+2:1:0", "0:0:1:9223372036854775808"} {
		_, err = usage.DecodeDaily(bad)
		require.Error(t, err, bad)
	}
	_, err = usage.Daily{Bytes: -1}.Encode()
	require.Error(t, err)
}

func FuzzDecodeConnection(f *testing.F) {
	for _, s := range []string{"1:1783000059000", "0:1", "9223372036854775807:9223372036854775807", "1:0:0:0", ""} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if got, err := usage.DecodeConnection(s); err == nil {
			raw, err := got.Encode()
			require.NoError(t, err)
			require.Equal(t, s, raw)
		}
	})
}

func FuzzDecodeDaily(f *testing.F) {
	for _, s := range []string{"1:2:3:4", "0:0:0:0", "0:0:0:-1", "1:9223372036854775807:0:0", ""} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if got, err := usage.DecodeDaily(s); err == nil {
			raw, err := got.Encode()
			require.NoError(t, err)
			require.Equal(t, s, raw)
		}
	})
}
