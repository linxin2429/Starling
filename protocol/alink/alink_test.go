package alink

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func nested(n int) string { return strings.Repeat(`{"a":`, n) + "1" + strings.Repeat("}", n) }

func codeOf(t *testing.T, err error) Code {
	t.Helper()
	if err == nil {
		return CodeOK
	}
	var e *Error
	if !errors.As(err, &e) || e.Message == "" || !strings.HasPrefix(e.Error(), "alink: ") {
		t.Fatalf("错误 %v 不是带说明的 *Error", err)
	}
	return e.Code
}

func TestParseRequest(t *testing.T) {
	t.Parallel()
	id64 := strings.Repeat("a", 64)
	tests := []struct {
		name, in string
		code     Code
		id       string // 出错时也应取得的 id
		noReply  bool
	}{
		{name: "协议 §4.1 示例", in: `{"id":"17310456000001","version":"1.0","ts":1731045600000,"method":"thing.property.post","params":{"temperature":23.5,"switch":1},"sys":{"ack":1}}`, code: 200, id: "17310456000001"},
		{name: "最少字段", in: `{"id":"a_-1","params":{}}`, code: 200, id: "a_-1"},
		{name: "params 为数组", in: `{"id":"1","params":[]}`, code: 200, id: "1"},
		{name: "params 的类型由调用方判定", in: `{"id":"1","params":3}`, code: 200, id: "1"},
		{name: "整数 id", in: `{"id":42,"params":{}}`, code: 200, id: "42"},
		{name: "整数 id 为 0", in: `{"id":0,"params":{}}`, code: 200, id: "0"},
		{name: "整数 id 上限", in: `{"id":9007199254740991,"params":{}}`, code: 200, id: "9007199254740991"},
		{name: "转义写法的键与 id", in: `{"\u0069d":"\u0061b","params":{}}`, code: 200, id: "ab"},
		{name: "未知字段忽略", in: `{"id":"1","params":{},"x":{"y":[1]},"ID":"2"}`, code: 200, id: "1"},
		{name: "次版本不同", in: `{"id":"1","version":"1.7","params":{}}`, code: 200, id: "1"},
		{name: "不需要应答", in: `{"id":"1","params":{},"sys":{"x":1,"ack":0}}`, code: 200, id: "1", noReply: true},
		{name: "空的 sys", in: `{"id":"1","params":{},"sys":{}}`, code: 200, id: "1"},
		{name: "首尾空白", in: " {\"id\":\"1\",\"params\":{}}\n", code: 200, id: "1"},
		{name: "id 64 字节", in: `{"id":"` + id64 + `","params":{}}`, code: 200, id: id64},
		{name: "嵌套恰为 16 层", in: `{"id":"1","params":` + nested(15) + `}`, code: 200, id: "1"},
		{name: "字符串中的括号不计层数", in: `{"id":"1","params":{"s":"\"` + strings.Repeat("[", 40) + `"}}`, code: 200, id: "1"},

		{name: "空报文", in: ``, code: 400},
		{name: "不是对象", in: `[1]`, code: 400},
		{name: "语法错误", in: `{"id":"1","params":{}`, code: 400},
		{name: "多余内容", in: `{"id":"1","params":{}}{}`, code: 400},
		{name: "最外层重复键", in: `{"id":"1","id":"2","params":{}}`, code: 400},
		{name: "内层重复键", in: `{"id":"1","params":{"a":1,"a":2}}`, code: 400},
		{name: "非法 UTF-8", in: "{\"id\":\"1\",\"params\":{\"a\":\"\xff\"}}", code: 400},
		{name: "缺少 id", in: `{"params":{}}`, code: 400},
		{name: "id 为空", in: `{"id":"","params":{}}`, code: 400},
		{name: "id 含非法字符", in: `{"id":"a.b","params":{}}`, code: 400},
		{name: "id 为负数", in: `{"id":-1,"params":{}}`, code: 400},
		{name: "id 为小数", in: `{"id":1.0,"params":{}}`, code: 400},
		{name: "id 超过 2^53−1", in: `{"id":9007199254740992,"params":{}}`, code: 400},
		{name: "id 远超 int64", in: `{"id":99999999999999999999,"params":{}}`, code: 400},
		{name: "id 为 null", in: `{"id":null,"params":{}}`, code: 400},
		{name: "id 超过 64 字节", in: `{"id":"` + id64 + `a","params":{}}`, code: 413},
		{name: "主版本不支持", in: `{"id":"1","version":"2.0","params":{}}`, code: 400, id: "1"},
		{name: "version 不是字符串", in: `{"id":"1","version":1.0,"params":{}}`, code: 400, id: "1"},
		{name: "method 不是字符串", in: `{"id":"1","method":1,"params":{}}`, code: 400, id: "1"},
		{name: "method 过长", in: `{"id":"1","method":"` + strings.Repeat("m", 129) + `","params":{}}`, code: 413, id: "1"},
		{name: "缺少 params", in: `{"id":"1","sys":{"ack":0}}`, code: 400, id: "1", noReply: true},
		{name: "sys 不是对象", in: `{"id":"1","params":{},"sys":1}`, code: 400, id: "1"},
		{name: "sys.ack 取值不合法", in: `{"id":"1","params":{},"sys":{"ack":true}}`, code: 400, id: "1"},
		{name: "嵌套 17 层", in: `{"id":"1","params":` + nested(16) + `,"sys":{"ack":0}}`, code: 413, id: "1", noReply: true},
		{name: "极深的嵌套", in: `{"id":"1","params":` + nested(20000) + `}`, code: 413},
		{name: "极深的数组", in: strings.Repeat("[", 20000), code: 413},
		{name: "超过 256 KB", in: `{"id":"1","params":{"a":"` + strings.Repeat("x", MaxPayloadBytes) + `"}}`, code: 413},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r, err := ParseRequest([]byte(tt.in))
			if got := codeOf(t, err); got != tt.code {
				t.Fatalf("错误码 %d（%v），期望 %d", got, err, tt.code)
			}
			if r.ID != tt.id || r.NoReply != tt.noReply {
				t.Fatalf("ID=%q NoReply=%v，期望 %q、%v", r.ID, r.NoReply, tt.id, tt.noReply)
			}
		})
	}

	r, err := ParseRequest([]byte(tests[0].in))
	if err != nil {
		t.Fatal(err)
	}
	ms, err := r.Timestamp.Millis()
	if err != nil || ms != 1731045600000 || r.Version != "1.0" || r.Method != "thing.property.post" ||
		string(r.Params) != `{"temperature":23.5,"switch":1}` {
		t.Fatalf("字段不符：%+v，%d，%v", r, ms, err)
	}
	if r, err = ParseRequest([]byte(`{"id":"1","params":{}}`)); err != nil || r.Version != Version || !r.Timestamp.IsZero() {
		t.Fatalf("缺省值不符：%+v，%v", r, err)
	}
}

func TestTimestamp(t *testing.T) {
	t.Parallel()
	at := time.UnixMilli(1731045600123)
	if ms, err := NewTimestamp(at).Millis(); err != nil || ms != at.UnixMilli() {
		t.Fatalf("NewTimestamp = %d，%v", ms, err)
	}
	for raw, want := range map[string]int64{"0": 0, "1731045600000": 1731045600000, `"1731045600000"`: 1731045600000} {
		if ms, err := ParseTimestamp([]byte(raw)).Millis(); err != nil || ms != want {
			t.Errorf("Millis(%s) = %d，%v", raw, ms, err)
		}
	}
	for _, raw := range []string{
		"", "null", "-1", "1.5", "1e12", `""`, `"`, `"2024-11-08T00:00:00Z"`, `" 1"`, "99999999999999999999", "{}",
	} {
		if _, err := ParseTimestamp([]byte(raw)).Millis(); !errors.Is(err, ErrInvalidTimestamp) {
			t.Errorf("Millis(%s) 错误 = %v", raw, err)
		}
	}
}

func TestParseReply(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, in string
		code     Code // 解析错误码
		want     Reply
	}{
		{name: "协议 §4.2 示例", in: `{"id":"17310456000001","code":200,"msg":"success","data":{}}`, code: 200, want: Reply{ID: "17310456000001", Code: 200, Msg: "success"}},
		{name: "设备自定义错误码", in: `{"id":7,"code":10001}`, code: 200, want: Reply{ID: "7", Code: 10001}},
		{name: "平台无法取得 id", in: `{"id":"","code":6801,"msg":"x"}`, code: 200, want: Reply{Code: 6801, Msg: "x"}},
		{name: "影子应答", in: `{"id":"1","method":"reply","code":501}`, code: 200, want: Reply{ID: "1", Method: "reply", Code: 501}},
		{name: "msg 类型不对时忽略", in: `{"id":"1","code":200,"msg":3}`, code: 200, want: Reply{ID: "1", Code: 200}},
		{name: "缺少 id", in: `{"code":200}`, code: 400},
		{name: "缺少 code", in: `{"id":"1"}`, code: 400},
		{name: "id 不合法", in: `{"id":"a b","code":200}`, code: 400},
		{name: "code 为字符串", in: `{"id":"1","code":"200"}`, code: 400},
		{name: "code 为小数", in: `{"id":"1","code":200.0}`, code: 400},
		{name: "code 溢出", in: `{"id":"1","code":4294967296}`, code: 400},
		{name: "method 不是字符串", in: `{"id":"1","code":200,"method":{}}`, code: 400},
		{name: "语法错误", in: `{"id":"1","code":200`, code: 400},
		{name: "嵌套过深", in: `{"id":"1","code":200,"data":` + nested(16) + `}`, code: 413},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r, err := ParseReply([]byte(tt.in))
			if got := codeOf(t, err); got != tt.code {
				t.Fatalf("错误码 %d（%v），期望 %d", got, err, tt.code)
			}
			if r.ID != tt.want.ID || r.Code != tt.want.Code || r.Msg != tt.want.Msg || r.Method != tt.want.Method {
				t.Fatalf("ParseReply = %+v，期望 %+v", r, tt.want)
			}
		})
	}
}

func TestParseDecoded(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, in string
		code     Code
		request  bool
		id       string
	}{
		{name: "请求", in: `{"id":"1","method":"thing.property.post","params":{}}`, code: 200, request: true, id: "1"},
		{name: "请求可以没有 id", in: `{"method":"thing.property.post","params":{}}`, code: 200, request: true},
		{name: "应答", in: `{"id":"9","method":"thing.service.reboot","code":200,"data":{}}`, code: 200, id: "9"},
		{name: "不是对象", in: `1`, code: 6801},
		{name: "缺少 method", in: `{"id":"1","params":{}}`, code: 6801},
		{name: "method 不是字符串", in: `{"id":"1","method":1,"params":{}}`, code: 6801},
		{name: "应答缺少 id", in: `{"method":"thing.property.set","code":200}`, code: 6801},
		{name: "应答的 id 不合法", in: `{"id":"a b","method":"thing.property.set","code":200}`, code: 400},
		{name: "应答的 code 不合法", in: `{"id":"1","method":"thing.property.set","code":"200"}`, code: 400},
		{name: "应答的 id 为空", in: `{"id":"","method":"thing.property.set","code":200}`, code: 6801},
		{name: "请求的 id 不合法", in: `{"id":"a b","method":"m","params":{}}`, code: 400},
		{name: "请求缺少 params", in: `{"id":"1","method":"m"}`, code: 400},
		{name: "嵌套过深", in: `{"method":"m","params":` + nested(16) + `}`, code: 413},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			d, err := ParseDecoded([]byte(tt.in))
			if got := codeOf(t, err); got != tt.code {
				t.Fatalf("错误码 %d（%v），期望 %d", got, err, tt.code)
			}
			if err != nil {
				if d != (Decoded{}) {
					t.Fatalf("出错时应返回零值：%+v", d)
				}
				return
			}
			if (d.Request != nil) != tt.request || (d.Reply != nil) == tt.request {
				t.Fatalf("类型不符：%+v", d)
			}
			if (tt.request && d.Request.ID != tt.id) || (!tt.request && d.Reply.ID != tt.id) {
				t.Fatalf("ID 不符：%+v", d)
			}
		})
	}
}
