package alink

import (
	"maps"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestEncodeRequest(t *testing.T) {
	t.Parallel()
	at := time.UnixMilli(1731045600000)
	tests := []struct {
		name string
		in   Request
		want string // 为空表示应失败
	}{
		{
			name: "全部字段，次序固定",
			in: Request{
				ID: "1", Version: "1.0", Timestamp: NewTimestamp(at), Method: "thing.property.post",
				Params: []byte(`{"b":1,"a":2}`), NoReply: true,
			},
			want: `{"id":"1","version":"1.0","ts":1731045600000,"method":"thing.property.post","params":{"b":1,"a":2},"sys":{"ack":0}}`,
		},
		{name: "缺省值", in: Request{ID: "1"}, want: `{"id":"1","version":"1.0","params":{}}`},
		{name: "params 为数组", in: Request{ID: "1", Params: []byte(`["a"]`)}, want: `{"id":"1","version":"1.0","params":["a"]}`},
		{name: "缺少 id", in: Request{}},
		{name: "id 不合法", in: Request{ID: "a b"}},
		{name: "id 过长", in: Request{ID: strings.Repeat("a", MaxIDBytes+1)}},
		{name: "params 不是合法 JSON", in: Request{ID: "1", Params: []byte(`{"a":`)}},
		{name: "params 有重复键", in: Request{ID: "1", Params: []byte(`{"a":1,"a":2}`)}},
		{name: "method 不是合法 UTF-8", in: Request{ID: "1", Method: "\xff"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			b, err := EncodeRequest(tt.in)
			if string(b) != tt.want || (err == nil) != (tt.want != "") {
				t.Fatalf("EncodeRequest = %s，%v，期望 %s", b, err, tt.want)
			}
			if err != nil {
				return
			}
			got, err := ParseRequest(b)
			if err != nil {
				t.Fatal(err)
			}
			again, err := EncodeRequest(got)
			if err != nil || string(again) != tt.want {
				t.Fatalf("往返后 = %s，%v", again, err)
			}
		})
	}
}

func TestEncodeReply(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		in   Reply
		want string // 为空表示应失败
	}{
		{name: "协议 §4.2 示例", in: Reply{ID: "17310456000001", Code: CodeOK}, want: `{"id":"17310456000001","code":200,"msg":"success","data":{}}`},
		{name: "无法取得请求 id", in: Reply{Code: CodeScriptFailed, Msg: "script failed"}, want: `{"id":"","code":6801,"msg":"script failed","data":{}}`},
		{name: "失败且没有说明", in: Reply{ID: "1", Code: CodeTooLarge}, want: `{"id":"1","code":413,"data":{}}`},
		{
			name: "带 method 与 data",
			in:   Reply{ID: "1", Method: "reply", Code: CodeOK, Msg: "ok", Data: []byte(`{"version":3}`)},
			want: `{"id":"1","method":"reply","code":200,"msg":"ok","data":{"version":3}}`,
		},
		{name: "data 不是合法 JSON", in: Reply{ID: "1", Code: CodeOK, Data: []byte(`{`)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			b, err := EncodeReply(tt.in)
			if string(b) != tt.want || (err == nil) != (tt.want != "") {
				t.Fatalf("EncodeReply = %s，%v，期望 %s", b, err, tt.want)
			}
			if err != nil {
				return
			}
			got, err := ParseReply(b)
			if err != nil {
				t.Fatal(err)
			}
			if got.ID != tt.in.ID || got.Code != tt.in.Code || got.Method != tt.in.Method {
				t.Fatalf("往返后 = %+v", got)
			}
		})
	}
}

// 逐行对照协议 §4.5 的两张表。
func TestCodeForReason(t *testing.T) {
	t.Parallel()
	const unknown = 2
	reasons := protocolReasons(t)
	if !maps.Equal(reasons, reasonCodes) {
		t.Fatalf("专用映射与协议不一致：代码 %v，协议 %v", reasonCodes, reasons)
	}
	for reason, want := range reasons { // 专用映射优先于状态码
		if got := CodeForReason(reason, unknown); got != want {
			t.Errorf("CodeForReason(%s) = %d，期望 %d", reason, got, want)
		}
	}
	for grpcCode, want := range map[uint32]Code{
		0: 500, 1: 504, 2: 500, 3: 460, 4: 504, 5: 404, 6: 409, 7: 403, 8: 429, 9: 412,
		10: 409, 11: 460, 12: 501, 13: 500, 14: 503, 15: 500, 16: 401, 99: 500,
	} {
		if got := CodeForReason("OTA_UNKNOWN_REASON", grpcCode); got != want {
			t.Errorf("状态码 %d → %d，期望 %d", grpcCode, got, want)
		}
	}
}

// protocolReasons 读取协议 §4.5 的专用映射。分号后的场景值由各调用方换算，不计入通用映射。
func protocolReasons(t *testing.T) map[string]Code {
	t.Helper()
	doc, err := os.ReadFile("../../docs/protocol/device-protocol-v1.md")
	if err != nil {
		t.Fatal(err)
	}
	_, section, ok := strings.Cut(string(doc), "### 4.5 ")
	if !ok {
		t.Fatal("协议缺少 §4.5")
	}
	_, rows, ok := strings.Cut(section, "| reason | code |\n|---|---|\n")
	if !ok {
		t.Fatal("协议 §4.5 缺少专用映射表")
	}
	rows, _, _ = strings.Cut(rows, "\n\n")
	codes := make(map[string]Code)
	pattern := regexp.MustCompile("`([A-Z][A-Z_0-9]*)`")
	for row := range strings.SplitSeq(rows, "\n") {
		left, right, ok := strings.Cut(strings.Trim(row, "| "), "|")
		names := pattern.FindAllStringSubmatch(left, -1)
		number, _, _ := strings.Cut(right, "；")
		n, err := strconv.ParseInt(strings.TrimSpace(number), 10, 32)
		if !ok || len(names) == 0 || err != nil {
			t.Fatalf("协议 §4.5 映射格式错误：%s", row)
		}
		for _, match := range names {
			if _, duplicate := codes[match[1]]; duplicate {
				t.Fatalf("协议 §4.5 重复的 reason：%s", match[1])
			}
			codes[match[1]] = Code(n)
		}
	}
	return codes
}
