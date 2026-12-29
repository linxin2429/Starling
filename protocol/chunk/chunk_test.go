package chunk

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/linxin2429/Starling/protocol/alink"
)

func TestParseRequest(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		params string
		want   Request
		err    error
	}{
		{"默认分片", `{"fileId":"fw-0190f3f0","offset":0}`, Request{"fw-0190f3f0", 0, 65536}, nil},
		{"最小与扩展", `{"fileId":"cfg-1","offset":8,"size":256,"extra":true}`, Request{"cfg-1", 8, 256}, nil},
		{"最大", `{"fileId":"` + strings.Repeat("a", 64) + `","offset":9223372036854775807,"size":131072}`, Request{strings.Repeat("a", 64), math.MaxInt64, 131072}, nil},
		{"空", "", Request{}, ErrInvalidRequest},
		{"非对象", "[]", Request{}, ErrInvalidRequest},
		{"尾部多余", `{"fileId":"cfg-1","offset":0}{}`, Request{}, ErrInvalidRequest},
		{"重复键", `{"fileId":"x","offset":0,"offset":1}`, Request{}, ErrInvalidRequest},
		{"缺少标识", `{"offset":0}`, Request{}, ErrInvalidRequest},
		{"标识大小写", `{"fileID":"x","offset":0}`, Request{}, ErrInvalidRequest},
		{"标识类型错误", `{"fileId":1,"offset":0}`, Request{}, ErrInvalidRequest},
		{"空标识", `{"fileId":"","offset":0}`, Request{}, ErrInvalidRequest},
		{"标识超长", `{"fileId":"` + strings.Repeat("中", 22) + `","offset":0}`, Request{}, ErrInvalidRequest},
		{"缺少偏移", `{"fileId":"x"}`, Request{}, ErrInvalidRequest},
		{"空偏移", `{"fileId":"x","offset":null}`, Request{}, ErrInvalidRequest},
		{"偏移类型错误", `{"fileId":"x","offset":"0"}`, Request{}, ErrInvalidRequest},
		{"小数", `{"fileId":"x","offset":0.1}`, Request{}, ErrInvalidRequest},
		{"指数", `{"fileId":"x","offset":1e3}`, Request{}, ErrInvalidRequest},
		{"空长度", `{"fileId":"x","offset":0,"size":null}`, Request{}, ErrInvalidRequest},
		{"类型错误", `{"fileId":"x","offset":0,"size":false}`, Request{}, ErrInvalidRequest},
		{"负偏移", `{"fileId":"x","offset":-1}`, Request{}, ErrOutOfRange},
		{"超大偏移", `{"fileId":"x","offset":9223372036854775808}`, Request{}, ErrOutOfRange},
		{"最小以下", `{"fileId":"x","offset":0,"size":255}`, Request{}, ErrOutOfRange},
		{"超长", `{"fileId":"x","offset":0,"size":131073}`, Request{}, ErrOutOfRange},
		{"长度溢出", `{"fileId":"x","offset":0,"size":18446744073709551616}`, Request{}, ErrOutOfRange},
		{"报文超长", `{"fileId":"x","offset":0}` + strings.Repeat(" ", alink.MaxPayloadBytes), Request{}, ErrInvalidRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := ParseRequest([]byte(tt.params))
			if !errors.Is(err, tt.err) || got != tt.want {
				t.Fatalf("ParseRequest() = %+v, %v，期望 %+v, %v", got, err, tt.want, tt.err)
			}
		})
	}
}

func TestRange(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name           string
		offset, length int64
		size, want     int
	}{
		{"完整", 256, 2048, 256, 256},
		{"尾部", 256, 300, 256, 44},
		{"无溢出", math.MaxInt64 - 1, math.MaxInt64, MaxSize, 1},
		{"空文件", 0, 0, 256, 0},
		{"负位置", -1, 1, 256, 0},
		{"等于长度", 2, 2, 256, 0},
		{"超过长度", 3, 2, 256, 0},
		{"分片太小", 0, 20, MinSize - 1, 0},
		{"分片太大", 0, 20, MaxSize + 1, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := Request{FileID: "cfg-1", Offset: tt.offset, Size: tt.size}
			offset, size, err := r.Range(tt.length)
			if tt.want == 0 {
				if !errors.Is(err, ErrOutOfRange) || size != 0 || offset != 0 {
					t.Fatalf("Range() = %d, %d, %v，期望越界", offset, size, err)
				}
				return
			}
			if err != nil || offset != tt.offset || size != tt.want {
				t.Fatalf("Range() = %d, %d, %v，期望 %d, %d", offset, size, err, tt.offset, tt.want)
			}
		})
	}
}

const (
	headerV1 = `{"id":"1001","code":200,"data":{"fileId":"fw-0190f3f0","offset":0,"size":9,"fileLength":9,"crc32":"cbf43926"}}`
	headerV2 = `{"id":"d-602","code":200,"data":{"fileId":"cfg-0190f3f1-0a1b-7c2d-8e3f-405162738495","offset":65536,"size":256,"fileLength":65792,"crc32":"29058c73"}}`
	headerV3 = `{"id":"d-603","code":6401,"msg":"offset out of range"}`
	headerV4 = `{"id":"","code":400}`
)

func frame(raw string, data []byte) []byte {
	prefix := binary.BigEndian.AppendUint16(nil, uint16(len(raw)))
	return append(append(prefix, raw...), data...)
}

// TestVectors 逐字节核对设备数据与文件设计 §5.6 的四个固定向量。
func TestVectors(t *testing.T) {
	t.Parallel()
	v2Data := make([]byte, 256)
	for i := range v2Data {
		v2Data[i] = byte(i)
	}
	tests := []struct {
		name, header        string
		headerLen, frameLen int
		reply               Reply
	}{
		{"V1", headerV1, 110, 121, Reply{ID: "1001", Code: alink.CodeOK, FileID: "fw-0190f3f0", Size: 9, Length: 9, Data: []byte("123456789")}},
		{"V2", headerV2, 150, 408, Reply{ID: "d-602", Code: alink.CodeOK, FileID: "cfg-0190f3f1-0a1b-7c2d-8e3f-405162738495", Offset: 65536, Size: 256, Length: 65792, Data: v2Data}},
		{"V3", headerV3, 54, 56, Reply{ID: "d-603", Code: alink.CodeDownloadRange, Msg: "offset out of range"}},
		{"V4", headerV4, 20, 22, Reply{Code: alink.CodeBadRequest}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			want := tt.reply
			var raw []byte
			var err error
			if want.Code == alink.CodeOK {
				req := Request{FileID: want.FileID, Offset: want.Offset, Size: DefaultSize}
				raw, err = Encode(want.ID, req, want.Length, want.Data)
			} else {
				raw, err = EncodeError(want.ID, want.Code, want.Msg)
			}
			if err != nil || len(raw) != tt.frameLen || int(binary.BigEndian.Uint16(raw)) != tt.headerLen || !bytes.Equal(raw, frame(tt.header, want.Data)) {
				t.Fatalf("编码结果错误：%q，%v", raw, err)
			}
			got, err := Decode(raw)
			if err != nil || got.Code != want.Code || got.Msg != want.Msg || got.ID != want.ID || got.FileID != want.FileID || got.Offset != want.Offset || got.Size != want.Size || got.Length != want.Length || !bytes.Equal(got.Data, want.Data) {
				t.Fatalf("解码结果错误：%+v，%v", got, err)
			}
		})
	}
}

func TestEncodeLimits(t *testing.T) {
	t.Parallel()
	msg := strings.Repeat("&", MaxHeader-len(headerV4)-len(`,"msg":""`))
	b, err := EncodeError("", alink.CodeBadRequest, msg)
	if err != nil || len(b) != MaxHeader+2 || !bytes.Contains(b, []byte(msg)) {
		t.Fatalf("编码边界或 HTML 转义错误：%q，%v", b, err)
	}
	if got, err := Decode(b); err != nil || got.Msg != msg {
		t.Fatalf("解码边界错误：%+v，%v", got, err)
	}
	for _, tt := range []struct {
		id   string
		code alink.Code
		msg  string
	}{
		{"", alink.CodeOK, ""},
		{"", 0, ""},
		{"", alink.MinDeviceCode, ""},
		{"bad id", alink.CodeBadRequest, ""},
		{"", alink.CodeInternal, msg + "x"},
		{"", alink.CodeInternal, strings.Repeat("x", MaxHeader+1)},
		{"", alink.CodeInternal, "\xff"},
	} {
		if _, err := EncodeError(tt.id, tt.code, tt.msg); !errors.Is(err, ErrInvalidFrame) {
			t.Errorf("非法错误应答未被拒绝：%+v", tt)
		}
	}
	for _, tt := range []struct {
		id   string
		r    Request
		data string
		want error
	}{
		{"d-1", Request{FileID: "fw-1", Offset: 3, Size: MinSize}, "", ErrOutOfRange},
		{"", Request{FileID: "fw-1", Size: MinSize}, "1", ErrInvalidFrame},
		{"d-1", Request{FileID: "", Size: MinSize}, "1", ErrInvalidFrame},
		{"d-1", Request{FileID: strings.Repeat("x", MaxFileID+1), Size: MinSize}, "1", ErrInvalidFrame},
		{"d-1", Request{FileID: "fw-1", Size: MinSize}, "", ErrInvalidFrame},
		{"d-1", Request{FileID: "fw-1", Size: MinSize}, "12", ErrInvalidFrame},
	} {
		if _, err := Encode(tt.id, tt.r, 1, []byte(tt.data)); !errors.Is(err, tt.want) {
			t.Errorf("非法分片应答：%+v，错误 %v", tt, err)
		}
	}
}

func TestDecodeInvalid(t *testing.T) {
	t.Parallel()
	data := []byte("123456789")
	for name, raw := range map[string][]byte{
		"空":        nil,
		"无头":       {0},
		"头不完整":     {0, 3, '{', '}'},
		"头过长":      frame(headerV4+strings.Repeat(" ", MaxHeader+1-len(headerV4)), nil),
		"缺少 id":    frame(`{"code":400}`, nil),
		"空 id":     frame(strings.Replace(headerV1, "1001", "", 1), data),
		"非法 id":    frame(strings.Replace(headerV1, "1001", "!", 1), data),
		"缺少 code":  frame(`{"id":"1"}`, nil),
		"重复 code":  frame(`{"id":"1","code":400,"code":200}`, nil),
		"成功缺少分片信息": frame(`{"id":"1","code":200}`, nil),
		"失败带数据":    frame(headerV3, data),
		"失败带分片信息":  frame(strings.Replace(headerV1, "200", "404", 1), nil),
		"末尾多余字节":   frame(headerV1, append(bytes.Clone(data), '!')),
		"数据截断":     frame(headerV1, data[:8]),
		"校验和错误":    frame(headerV1, []byte("123456788")),
		"校验和大写":    frame(strings.Replace(headerV1, "cbf", "CBF", 1), data),
		"缺少偏移":     frame(strings.Replace(headerV1, `"offset":0,`, "", 1), data),
		"负偏移":      frame(strings.Replace(headerV1, `"offset":0`, `"offset":-1`, 1), data),
		"加法溢出":     frame(strings.NewReplacer(`"offset":0`, `"offset":9223372036854775806`, `"fileLength":9`, `"fileLength":9223372036854775807`).Replace(headerV1), data),
		"超过文件长度":   frame(strings.Replace(headerV1, `"fileLength":9`, `"fileLength":8`, 1), data),
		"非末片长度不足":  frame(strings.Replace(headerV1, `"fileLength":9`, `"fileLength":10`, 1), data),
		"空文件":      frame(strings.Replace(headerV1, `"fileLength":9`, `"fileLength":0`, 1), data),
		"空文件标识":    frame(strings.Replace(headerV1, "fw-0190f3f0", "", 1), data),
	} {
		if _, err := Decode(raw); !errors.Is(err, ErrInvalidFrame) {
			t.Errorf("%s 未被拒绝，错误 %v", name, err)
		}
	}
	extra := strings.NewReplacer(`"code":`, `"extra":1,"code":`, `"offset":`, `"unknown":{},"offset":`).Replace(headerV1)
	if _, err := Decode(frame(extra, data)); err != nil {
		t.Fatalf("拒绝了带扩展字段的应答：%v", err)
	}
}

// TestMaxPayload 核对最大数据段及不足 8 位的 CRC。解码返回的数据切片不得覆盖接收缓冲区中的后续帧。
func TestMaxPayload(t *testing.T) {
	t.Parallel()
	req := Request{FileID: "cfg-1", Size: MaxSize}
	raw, err := Encode("1", req, MaxSize, make([]byte, MaxSize))
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, 0xff)
	reply, err := Decode(raw[:len(raw)-1])
	if err != nil || reply.Size != MaxSize || cap(reply.Data) != MaxSize {
		t.Fatalf("最大分片的有效范围错误：size=%d，cap=%d，%v", reply.Size, cap(reply.Data), err)
	}
	raw, err = Encode("2", req, 1, []byte("&"))
	if err != nil || !bytes.Contains(raw, []byte(`"crc32":"000f6a70"`)) {
		t.Fatalf("CRC 不是 8 位小写十六进制：%q，%v", raw, err)
	}
}
