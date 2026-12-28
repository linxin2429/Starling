package session_test

import (
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/session"
)

const (
	productKey = "aBcD1234"
	deviceName = "pump-0001"
)

func sample() session.Session {
	return session.Session{
		TenantID:  uuid.MustParse("0190a6b2-6c1e-7cc0-8000-000000000001"),
		ProductID: uuid.MustParse("0190a6b2-6c1e-7cc0-8000-000000000002"),
		DeviceID:  uuid.MustParse("0190a6b2-6c1e-7cc0-8000-000000000003"),
		Node:      "connector-01", ConnectionID: "aBcD1234.pump-0001#1800000000000001",
		Epoch: 1800000000000001, Revision: 5,
		ConnectTime: time.UnixMilli(1800000000123).UTC(), MQTTVersion: "5",
	}
}

func TestKeys(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "iot:sess:{aBcD1234.pump-0001}", session.Key(productKey, deviceName))
	assert.Equal(t, "iot:sess:{aBcD1234.pump-0001}:epoch", session.EpochKey(productKey, deviceName))
	assert.Equal(t, "iot:node:index", session.NodeIndexKey())
	assert.Equal(t, "iot:node:{connector-01}:sess", session.NodeSessionsKey("connector-01"))
}

func TestEncoding(t *testing.T) {
	t.Parallel()
	s := sample()
	fields := session.Encode(s)
	assert.Equal(t, map[string]string{
		"tid": "0190a6b26c1e7cc08000000000000001",
		"pid": "0190a6b26c1e7cc08000000000000002",
		"did": "0190a6b26c1e7cc08000000000000003",
		"gw":  "", "epoch": "1800000000000001", "rev": "5",
		"node": "connector-01", "conn": "aBcD1234.pump-0001#1800000000000001",
		"ts": "1800000000123", "mv": "5",
	}, fields)
	fields["future"] = "value"
	got, err := session.Decode(fields)
	require.NoError(t, err)
	assert.Equal(t, s, got)
	assert.True(t, got.Matches(s.TenantID, s.DeviceID))
	assert.False(t, got.Matches(s.ProductID, s.DeviceID), "其他租户")
	assert.False(t, got.Matches(s.TenantID, s.ProductID), "设备同名重建")
	assert.False(t, (session.Session{}).Matches(uuid.Nil, uuid.Nil))

	s.MQTTVersion = "3.1.1"
	s.ConnectionID = "gateway01.box-42#42"
	s.GatewayID = uuid.MustParse("0190a6b2-6c1e-7cc0-8000-000000000004")
	fields = session.Encode(s)
	assert.Equal(t, "0190a6b26c1e7cc08000000000000004", fields["gw"])
	got, err = (session.DeviceKey{ProductKey: productKey, DeviceName: deviceName}).Decode(fields)
	require.NoError(t, err)
	assert.Equal(t, s, got)
}

func TestInvalidSession(t *testing.T) {
	t.Parallel()
	valid := session.Encode(sample())
	for key := range valid {
		t.Run("missing "+key, func(t *testing.T) {
			fields := maps.Clone(valid)
			delete(fields, key)
			got, err := session.Decode(fields)
			require.ErrorIs(t, err, session.ErrInvalidSession)
			assert.Zero(t, got)
		})
	}
	for _, tc := range []struct{ name, key, value string }{
		{"invalid id", "tid", "not-an-id"},
		{"empty id", "pid", strings.Repeat("0", 32)},
		{"bad gateway", "gw", "abcdefghijklmnopqrstuvwxyZ000001"},
		{"invalid node", "node", "a.>"},
		{"long node", "node", strings.Repeat("a", 65)},
		{"empty conn", "conn", ""},
		{"bad conn", "conn", "\xff"},
		{"long conn", "conn", strings.Repeat("a", 129)},
		{"wrong version", "mv", "3"},
		{"invalid rev", "rev", "1.1"},
		{"negative rev", "rev", "-1"},
		{"overflow epoch", "epoch", "9223372036854775808"},
		{"zero epoch", "epoch", "0"},
		{"negative time", "ts", "-1"},
		{"timestamp overflow", "ts", "253402300800000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields := maps.Clone(valid)
			fields[tc.key] = tc.value
			got, err := session.Decode(fields)
			require.ErrorIs(t, err, session.ErrInvalidSession)
			assert.Zero(t, got)
		})
	}
}

func FuzzDecode(f *testing.F) {
	keys := []string{"tid", "pid", "did", "gw", "node", "epoch", "conn", "ts", "rev", "mv"}
	valid := session.Encode(sample())
	for i, key := range keys {
		f.Add(byte(i), valid[key])
		f.Add(byte(i), "")
	}
	f.Add(byte(3), valid["did"])
	f.Add(byte(9), "3.1.1")
	f.Add(byte(6), "gateway01.box-42#42")
	f.Fuzz(func(t *testing.T, selector byte, value string) {
		fields := maps.Clone(valid)
		fields[keys[int(selector)%len(keys)]] = value
		s, err := session.Decode(fields)
		if err != nil {
			require.ErrorIs(t, err, session.ErrInvalidSession)
			require.Zero(t, s)
			return
		}
		key := session.DeviceKey{ProductKey: productKey, DeviceName: deviceName}
		checked, err := key.Decode(fields)
		own := strings.HasPrefix(s.ConnectionID, productKey+"."+deviceName+"#")
		if own == (s.GatewayID == uuid.Nil) {
			require.NoError(t, err)
			assert.Equal(t, s, checked)
		} else {
			require.ErrorIs(t, err, session.ErrInvalidSession)
			require.Zero(t, checked)
		}
		roundTrip, err := session.Decode(session.Encode(s))
		require.NoError(t, err)
		assert.Equal(t, s, roundTrip)
	})
}

func BenchmarkDecode(b *testing.B) {
	fields := session.Encode(sample())
	b.ReportAllocs()
	for b.Loop() {
		if _, err := session.Decode(fields); err != nil {
			b.Fatal(err)
		}
	}
}
