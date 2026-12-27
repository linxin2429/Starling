// SPDX-License-Identifier: MIT

package packets

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

// FuzzDecodeLength 检查合法长度解码后再次编码保持数值，并正确报告实际消耗的字节数。
func FuzzDecodeLength(f *testing.F) {
	for _, size := range []int64{0, 1, 127, 128, 16383, 16384, 2097151, 2097152, 268435455} {
		var buf bytes.Buffer
		encodeLength(&buf, size)
		f.Add(buf.Bytes())
	}
	f.Add([]byte{})
	f.Add([]byte{0x80})
	f.Add([]byte{0x80, 0x80, 0x80, 0x80, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 16 {
			return
		}
		buf := bytes.NewReader(data)
		n, used, err := DecodeLength(buf)
		if err != nil {
			return
		}
		if used > 4 || used != len(data)-buf.Len() || used == 0 || n < 0 || n > 268435455 {
			t.Fatalf("长度或消耗字节数不一致: n=%d used=%d", n, used)
		}
		var encoded bytes.Buffer
		encodeLength(&encoded, int64(n))
		got, _, err := DecodeLength(&encoded)
		if err != nil || got != n || encoded.Len() != 0 {
			t.Fatalf("长度往返失败: got=%d want=%d err=%v", got, n, err)
		}
	})
}

// FuzzPacketDecode 使用上游的 MQTT 3.1.1 与 5.0 报文样本覆盖固定头和全部控制报文解码器。
// 直接以实际输入长度作为剩余长度，避免根据报文内声明的长度分配内存。
func FuzzPacketDecode(f *testing.F) {
	decode := [...]func(*Packet, []byte) error{
		Connect:     (*Packet).ConnectDecode,
		Connack:     (*Packet).ConnackDecode,
		Publish:     (*Packet).PublishDecode,
		Puback:      (*Packet).PubackDecode,
		Pubrec:      (*Packet).PubrecDecode,
		Pubrel:      (*Packet).PubrelDecode,
		Pubcomp:     (*Packet).PubcompDecode,
		Subscribe:   (*Packet).SubscribeDecode,
		Suback:      (*Packet).SubackDecode,
		Unsubscribe: (*Packet).UnsubscribeDecode,
		Unsuback:    (*Packet).UnsubackDecode,
		Pingreq:     (*Packet).PingreqDecode,
		Pingresp:    (*Packet).PingrespDecode,
		Disconnect:  (*Packet).DisconnectDecode,
		Auth:        (*Packet).AuthDecode,
	}
	for kind := Connect; kind <= Auth; kind++ {
		for _, tc := range TPacketData[kind] {
			if len(tc.RawBytes) < 2 {
				continue
			}
			body := bytes.NewBuffer(tc.RawBytes[1:])
			if _, _, err := DecodeLength(body); err == nil {
				f.Add(tc.Packet != nil && tc.Packet.ProtocolVersion == 5, tc.RawBytes[0], body.Bytes())
			}
		}
	}
	f.Fuzz(func(t *testing.T, v5 bool, header byte, body []byte) {
		if len(body) > 64<<10 {
			return
		}
		pk := Packet{ProtocolVersion: 4}
		if v5 {
			pk.ProtocolVersion = 5
		}
		if err := pk.FixedHeader.Decode(header); err != nil || pk.FixedHeader.Type == Reserved {
			return
		}
		pk.FixedHeader.Remaining = len(body)
		var encoded bytes.Buffer
		pk.FixedHeader.Encode(&encoded)
		if encoded.Bytes()[0] != header {
			t.Fatal("固定头重新编码后标志变化")
		}
		if err := decode[pk.FixedHeader.Type](&pk, body); err != nil {
			return
		}
		if len(pk.Payload) > len(body) {
			t.Fatal("解码后的载荷超过输入长度")
		}
	})
}

// FuzzPropertiesDecode 覆盖不同控制报文的 MQTT 5.0 属性。成功解码的属性不能指向输入缓冲区以外。
func FuzzPropertiesDecode(f *testing.F) {
	f.Add(Connect, []byte{3, PropReceiveMaximum, 0, 1})
	f.Add(Publish, []byte{2, PropPayloadFormat, 1})
	f.Add(Subscribe, []byte{2, PropSubscriptionIdentifier, 1})
	f.Add(WillProperties, []byte{5, PropWillDelayInterval, 0, 0, 0, 1})
	f.Add(Disconnect, []byte{0})
	f.Add(Auth, []byte{})
	f.Fuzz(func(t *testing.T, kind byte, data []byte) {
		if len(data) > 64<<10 {
			return
		}
		var props Properties
		n, err := props.Decode(kind, bytes.NewBuffer(data))
		if err == nil && (n < 1 || n > len(data)) {
			t.Fatalf("属性长度 %d 超过输入范围 %d", n, len(data))
		}
	})
}

func TestSubscribeMissingOptions(t *testing.T) {
	for _, tc := range []struct {
		version byte
		body    []byte
	}{
		{4, []byte{0, 1, 0, 1, 'a'}},
		{5, []byte{0, 1, 0, 0, 1, 'a'}},
	} {
		pk := Packet{ProtocolVersion: tc.version, FixedHeader: FixedHeader{Type: Subscribe}}
		require.ErrorIs(t, pk.SubscribeDecode(tc.body), ErrMalformedQos)
		require.Empty(t, pk.Filters)
	}
}
