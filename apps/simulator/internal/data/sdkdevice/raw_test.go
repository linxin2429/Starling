package sdkdevice

import (
	"bytes"
	"encoding/binary"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/assets"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
)

func FuzzRawFrame(f *testing.F) {
	for _, v := range assets.Vectors() {
		f.Add(v.Input)
		f.Add(v.Output)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		if p, e := parseFrame(b); e == nil && !bytes.Equal(b, p.bytes()) {
			t.Fatal("帧无法往返")
		}
		_, _, _ = decodeAck(b)
	})
}

func TestFirstWriteTimestamp(t *testing.T) {
	d := new(driver)
	h := d.hooks()
	h.UplinkSending("", time.UnixMilli(1))
	h.UplinkSending("prop", time.UnixMilli(2))
	h.UplinkSending("reply", time.UnixMilli(3))
	h.UplinkSending("prop", time.UnixMilli(4))
	require.Equal(t, []attempt{{id: "prop", sent: 2}, {id: "reply", sent: 3}}, d.attempts)
}

func TestRawVectors(t *testing.T) {
	for _, v := range assets.Vectors() {
		t.Run(v.Name, func(t *testing.T) {
			b, doc := v.Input, v.Output
			if v.Function == "protocolToRawData" {
				b, doc = doc, b
			}
			f, err := parseFrame(b)
			if v.Invalid {
				require.ErrorIs(t, err, errFrame)
				return
			}
			require.NoError(t, err)
			require.Equal(t, b, f.bytes())
			var p struct {
				ID     string         `json:"id"`
				Method string         `json:"method"`
				Code   int            `json:"code"`
				Params jsontext.Value `json:"params"`
				Data   jsontext.Value `json:"data"`
				TS     uint64         `json:"ts"`
				Sys    struct {
					Ack byte `json:"ack"`
				} `json:"sys"`
			}
			require.NoError(t, json.Unmarshal(doc, &p))
			require.Equal(t, p.ID, f.id)
			require.Equal(t, p.TS, f.ts)
			switch f.kind {
			case rawRequest:
				id, ok := frameID(b)
				require.True(t, ok)
				require.Equal(t, p.ID, id)
				require.Equal(t, p.Method, method(f.body))
				require.JSONEq(t, string(p.Params), string(f.body[2:]))
				answer, ok := rawError(b, 504)
				require.True(t, ok)
				got, e := parseFrame(answer)
				require.NoError(t, e)
				require.Equal(t, rawResponse, got.kind)
				require.Equal(t, p.Method, method(got.body))
				require.Equal(t, uint16(504), binary.BigEndian.Uint16(got.body[2:]))
			case rawResponse:
				require.Equal(t, p.Method, method(f.body))
				require.Equal(t, p.Code, int(binary.BigEndian.Uint16(f.body[2:])))
				require.JSONEq(t, string(p.Data), string(f.body[4:]))
			case rawAck:
				id, code, e := decodeAck(b)
				require.NoError(t, e)
				require.Equal(t, p.ID, id)
				require.Equal(t, p.Code, code)
			default:
				require.Equal(t, p.Sys.Ack, f.ack)
				checkRawParams(t, f, p.Method, p.Params)
			}
		})
	}
}

func checkRawParams(t *testing.T, f frame, name string, params []byte) {
	t.Helper()
	p := f.body
	switch f.kind {
	case rawBatch:
		require.Equal(t, "thing.batch.post", name)
		require.Equal(t, byte(1), p[0])
		require.Equal(t, f.ts, binary.BigEndian.Uint64(p[1:]))
		p = p[9:]
		points := p[rowBytes(p):]
		require.Equal(t, byte(1), points[0])
		require.Equal(t, f.ts+1, binary.BigEndian.Uint64(points[1:]))
		require.Equal(t, uint64(3), binary.BigEndian.Uint64(points[9:]))
		require.Contains(t, string(params), `"events":{"sample":[`)
	case rawEvent:
		require.Equal(t, "thing.event.sample.post", name)
		require.Equal(t, uint64(3), binary.BigEndian.Uint64(p))
		require.JSONEq(t, `{"time":1731045600000,"value":{"n":3}}`, string(params))
		return
	case rawFault:
		require.Equal(t, byte(3), p[0])
		require.Contains(t, []uint32{100, 0x80000000 | 20000}, binary.BigEndian.Uint32(p[1:]))
		p = p[5:]
		fallthrough
	default:
		require.Equal(t, "thing.property.post", name)
		require.JSONEq(t, `{"seq":1,"v1":12.5,"v3":-1.75}`, string(params))
	}
	require.Equal(t, uint64(1), binary.BigEndian.Uint64(p))
	require.Equal(t, byte(5), p[8])
	require.InDelta(t, 12.5, math.Float64frombits(binary.BigEndian.Uint64(p[9:])), 1e-10)
	require.InDelta(t, -1.75, math.Float64frombits(binary.BigEndian.Uint64(p[17:])), 1e-10)
}

func TestRawGeneration(t *testing.T) {
	m := load.Message{Kind: load.Property, Width: 4, Seq: 2, Timestamp: 22, Properties: 3, Events: 2, EventNo: 3}
	for kind, want := range map[load.Kind]byte{load.Property: 1, load.Event: 2, load.Batch: 3, load.Reply: 5} {
		m.Kind = kind
		b, err := encodeRaw(m, "A-1", 10)
		require.NoError(t, err)
		f, err := parseFrame(b)
		require.NoError(t, err)
		require.Equal(t, want, f.kind)
		if f.kind == rawBatch {
			require.Equal(t, byte(3), f.body[0])
			require.Equal(t, uint64(4), binary.BigEndian.Uint64(f.body[9+2*41:]))
			require.Equal(t, byte(2), f.body[1+3*41])
		}
	}
	m.Kind = load.Property
	for i, kind := range []string{"loop", "alloc", "busy", "native", "regex"} {
		a := &scenario.Action{Fault: kind}
		m.Fault = a
		if kind == "busy" {
			a.FrameBytes = 65536
			a.DecodeCost = 45 * time.Millisecond
			a.EncodeCost = 1200 * time.Microsecond
		}
		id := m.RawID("A-1", 10)
		b, err := encodeRaw(m, id, 10)
		require.NoError(t, err)
		f, err := parseFrame(b)
		require.NoError(t, err)
		require.Equal(t, i+1, int(f.body[0]))
		if kind == "busy" {
			require.Len(t, b, 65536)
			require.Equal(t, "A-1_c", f.id)
			require.Equal(t, uint32(0x80000000|45000), binary.BigEndian.Uint32(f.body[1:]))
			a.FrameBytes = 1
			_, err = encodeRaw(m, id, 10)
			require.Error(t, err)
		}
	}
	b := assets.BusyFrame(50)
	f, err := parseFrame(b)
	require.NoError(t, err)
	require.Equal(t, uint32(50), binary.BigEndian.Uint32(f.body[1:]))
}

func TestInvalidFrames(t *testing.T) {
	for _, m := range []load.Message{
		{},
		{Kind: load.Property, Width: -1},
		{Timestamp: -1},
		{Kind: load.Property, Width: 2, Fault: &scenario.Action{Fault: "missing"}},
	} {
		_, err := encodeRaw(m, "A", 1)
		require.Error(t, err)
	}
	for _, payload := range [][]byte{nil, {1, 2, 3}, []byte("{}"), assets.BusyFrame(1)} {
		_, _, err := decodeAck(payload)
		require.Error(t, err)
		_, ok := rawError(payload, 429)
		require.False(t, ok)
	}
	id, code, err := decodeAck([]byte(`{"id":"","code":6801}`))
	require.NoError(t, err)
	require.Empty(t, id)
	require.Equal(t, 6801, code)
	for _, p := range [][]byte{nil, {0, 0}, {1, 1}, make([]byte, 16), {1, 0, 0, 0, 0, 0, 0, 0, 0, 0}, {0, 1, 223}} {
		require.False(t, validBatch(p))
	}
	for _, v := range [][]byte{nil, {1}, {3, 5}, {7, 9}} {
		require.Empty(t, method(v))
	}
	require.Equal(t, "thing.service.slow", method([]byte{3, 2}))
	require.Equal(t, "thing.service.count", method([]byte{3, 3}))
}
