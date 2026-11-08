package gb28181

import (
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSDPMarshalParseRoundTrip(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		sdp  SDP
	}{
		{name: "udp offer", sdp: SDP{
			Origin: "34020000002000000001", SessionName: SessionPlay, IP: "172.20.0.2", Media: "video", Port: 30012,
			Transport: TransportUDP, Direction: DirectionRecvOnly, RTPMaps: DefaultPSRTPMaps(), SSRC: "0200000001",
		}},
		{name: "tcp passive offer", sdp: SDP{
			Origin: "34020000002000000001", SessionName: SessionPlay, IP: "10.0.0.1", Media: "video", Port: 30000,
			Transport: TransportTCP, Setup: SetupPassive, Direction: DirectionRecvOnly, RTPMaps: DefaultPSRTPMaps(),
			SSRC: "0200000002", Format: "v/2/4///a///",
		}},
		{name: "ipv6 answer", sdp: SDP{
			Origin: "34020000001320000001", SessionName: SessionPlay, IP: "fd00::5", Media: "video", Port: 9,
			Transport: TransportTCP, Setup: SetupActive, Direction: DirectionSendOnly,
			RTPMaps: []RTPMap{{PayloadType: 96, Encoding: "PS", ClockRate: 90000}}, SSRC: "0200000003",
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			raw := tt.sdp.Marshal()
			assert.True(t, strings.HasSuffix(string(raw), "\r\n"))
			got, err := ParseSDP(raw)
			require.NoError(t, err)
			if diff := cmp.Diff(tt.sdp, got); diff != "" {
				t.Fatalf("round trip mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSDPMarshalDefaults(t *testing.T) {
	t.Parallel()
	raw := string(SDP{Origin: "1", SessionName: SessionPlay, IP: "1.2.3.4", Port: 1, Transport: TransportTCP}.Marshal())
	assert.Contains(t, raw, "m=video 1 TCP/RTP/AVP \r\n")
	assert.Contains(t, raw, "a=connection:new\r\n")
	assert.NotContains(t, raw, "a=setup")
	assert.NotContains(t, raw, "y=")
}

func TestParseSDPDeviceAnswer(t *testing.T) {
	t.Parallel()
	// 典型海康设备应答：LF 换行、会话级 c=、多余的 a= 属性与第二个音频媒体段。
	raw := "v=0\n" +
		"o=34020000001320000001 0 0 IN IP4 192.168.1.64\n" +
		"s=Play\n" +
		"c=IN IP4 192.168.1.64\n" +
		"t=0 0\n" +
		"m=video 15060 RTP/AVP 96\n" +
		"a=sendonly\n" +
		"a=rtpmap:96 PS/90000\n" +
		"a=filesize:0\n" +
		"a=rtpmap:97 H264/90000\n" +
		"m=audio 15062 RTP/AVP 8\n" +
		"c=IN IP4 192.168.1.65\n" +
		"a=rtpmap:8 PCMA/8000/1\n" +
		"y=0200000001\n" +
		"f=\n"
	got, err := ParseSDP([]byte(raw))
	require.NoError(t, err)
	assert.Equal(t, "192.168.1.64", got.IP)
	assert.Equal(t, 15060, got.Port)
	assert.Equal(t, TransportUDP, got.Transport)
	assert.Equal(t, DirectionSendOnly, got.Direction)
	assert.Equal(t, []RTPMap{{PayloadType: 96, Encoding: "PS", ClockRate: 90000}}, got.RTPMaps)
	assert.Equal(t, "0200000001", got.SSRC)
}

func TestParseSDPMediaLevelConnection(t *testing.T) {
	t.Parallel()
	raw := "v=0\r\nc=IN IP4 1.1.1.1\r\nm=video 5 RTP/AVP 96\r\nc=IN IP4 2.2.2.2\r\n"
	got, err := ParseSDP([]byte(raw))
	require.NoError(t, err)
	assert.Equal(t, "2.2.2.2", got.IP)
}

func TestParseSDPErrors(t *testing.T) {
	t.Parallel()
	base := "v=0\r\nc=IN IP4 1.1.1.1\r\nm=video 5 RTP/AVP 96\r\n"
	tests := []struct {
		name string
		raw  string
	}{
		{name: "missing version", raw: "c=IN IP4 1.1.1.1\r\nm=video 5 RTP/AVP 96\r\n"},
		{name: "bad version", raw: "v=1\r\n" + base[5:]},
		{name: "missing connection", raw: "v=0\r\nm=video 5 RTP/AVP 96\r\n"},
		{name: "missing media", raw: "v=0\r\nc=IN IP4 1.1.1.1\r\n"},
		{name: "hostname connection", raw: "v=0\r\nc=IN IP4 zlm.local\r\nm=video 5 RTP/AVP 96\r\n"},
		{name: "bad connection", raw: "v=0\r\nc=IN 1.1.1.1\r\nm=video 5 RTP/AVP 96\r\n"},
		{name: "bad port", raw: "v=0\r\nc=IN IP4 1.1.1.1\r\nm=video 70000 RTP/AVP 96\r\n"},
		{name: "short media", raw: "v=0\r\nc=IN IP4 1.1.1.1\r\nm=video 5 RTP/AVP\r\n"},
		{name: "bad proto", raw: "v=0\r\nc=IN IP4 1.1.1.1\r\nm=video 5 RTP/SAVP 96\r\n"},
		{name: "bad payload", raw: "v=0\r\nc=IN IP4 1.1.1.1\r\nm=video 5 RTP/AVP 200\r\n"},
		{name: "bad rtpmap", raw: base + "a=rtpmap:96\r\n"},
		{name: "bad rtpmap pt", raw: base + "a=rtpmap:x PS/90000\r\n"},
		{name: "bad rtpmap clock", raw: base + "a=rtpmap:96 PS/abc\r\n"},
		{name: "bad ssrc", raw: base + "y=abc\r\n"},
		{name: "malformed line", raw: base + "garbage\r\n"},
		{name: "too large", raw: base + strings.Repeat("a=x\r\n", MaxSDPSize)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := ParseSDP([]byte(tt.raw))
			require.ErrorIs(t, err, ErrSDP)
		})
	}
}

func FuzzParseSDP(f *testing.F) {
	f.Add(SDP{
		Origin: "34020000002000000001", SessionName: SessionPlay, IP: "172.20.0.2", Media: "video", Port: 30012,
		Transport: TransportTCP, Setup: SetupPassive, Direction: DirectionRecvOnly, RTPMaps: DefaultPSRTPMaps(),
		SSRC: "0200000001",
	}.Marshal())
	f.Add([]byte("v=0\nc=IN IP6 ::1\nm=video 0 RTP/AVP 96\ny=1\n"))
	f.Add([]byte("v=0\r\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		got, err := ParseSDP(data)
		if err != nil {
			require.ErrorIs(t, err, ErrSDP)
			return
		}
		require.LessOrEqual(t, len(data), MaxSDPSize)
		require.GreaterOrEqual(t, got.Port, 0)
		require.LessOrEqual(t, got.Port, 65535)
		// 只要解析成功，重新编码后必须能再次解析，且关键字段一致。
		again, err := ParseSDP(got.Marshal())
		if strings.ContainsAny(got.Origin+got.SessionName+got.Format+got.Media, "\r\n") {
			return
		}
		require.NoError(t, err)
		require.Equal(t, got.IP, again.IP)
		require.Equal(t, got.Port, again.Port)
		require.Equal(t, got.Transport, again.Transport)
		require.Equal(t, got.SSRC, again.SSRC)
	})
}
