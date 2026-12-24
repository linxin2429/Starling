package alink

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// checkError 断言解析失败一定是带有允许错误码的 *Error。
func checkError(t *testing.T, err error, allowed ...Code) {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("未声明的错误：%v", err)
	}
	for _, c := range allowed {
		if e.Code == c {
			return
		}
	}
	t.Fatalf("错误码 %d 不在允许范围：%v", e.Code, err)
}

// FuzzParseRequest 断言：错误码只有 400 与 413；取得的 ID 一定合法；成功的报文重新编码后结果不变。
func FuzzParseRequest(f *testing.F) {
	for _, s := range []string{
		`{"id":"17310456000001","version":"1.0","ts":1731045600000,"method":"thing.property.post","params":{"temperature":23.5},"sys":{"ack":1}}`,
		`{"id":42,"params":[],"sys":{"ack":0}}`, `{"id":"1","id":"2","params":{}}`, `{"id":"1","ts":"1","params":{"a":"\u0000\\"}}`,
		`{"\u0069d":"\u0061","params":{}}`, `{"id":"1","params":` + nested(16) + `}`, ``, `[]`, `{"id":"1","params":{}}x`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, payload []byte) {
		r, err := ParseRequest(payload)
		if r.ID != "" && !validID(r.ID) {
			t.Fatalf("取得的 id 不合法：%q", r.ID)
		}
		if err != nil {
			checkError(t, err, CodeBadRequest, CodeTooLarge)
			return
		}
		if len(payload) > MaxPayloadBytes || !json.Valid(payload) || len(r.Method) > MaxMethodBytes ||
			!strings.HasPrefix(r.Version, "1") || !json.Valid(r.Params) {
			t.Fatalf("接受了不合法的报文：%q → %+v", payload, r)
		}
		first, err := EncodeRequest(r)
		if err != nil {
			t.Fatalf("不能重新编码 %q：%v", payload, err)
		}
		again, err := ParseRequest(first)
		if err != nil {
			// 转义写法经规范化后可能变长，只允许因此超过长度上限
			if len(first) > MaxPayloadBytes {
				return
			}
			t.Fatalf("不能解析编码结果 %q：%v", first, err)
		}
		second, err := EncodeRequest(again)
		if err != nil || !bytes.Equal(first, second) {
			t.Fatalf("编码结果不稳定：%q 与 %q，%v", first, second, err)
		}
	})
}

// FuzzParseReply 断言：错误码只有 400 与 413；成功的报文重新编码后 id、code、method 不变。
func FuzzParseReply(f *testing.F) {
	for _, s := range []string{
		`{"id":"17310456000001","code":200,"msg":"success","data":{}}`, `{"id":"","code":6801,"msg":"x"}`,
		`{"id":7,"code":10001}`, `{"id":"1","method":"reply","code":-1,"msg":3}`, `{"id":"1","code":1e2}`, `null`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, payload []byte) {
		r, err := ParseReply(payload)
		if err != nil {
			checkError(t, err, CodeBadRequest, CodeTooLarge)
			return
		}
		b, err := EncodeReply(r)
		if err != nil {
			t.Fatalf("不能重新编码 %q：%v", payload, err)
		}
		again, err := ParseReply(b)
		if err != nil {
			if len(b) > MaxPayloadBytes {
				return
			}
			t.Fatalf("不能解析编码结果 %q：%v", b, err)
		}
		if again.ID != r.ID || again.Code != r.Code || again.Method != r.Method {
			t.Fatalf("往返不一致：%+v 与 %+v", r, again)
		}
	})
}

// FuzzParseDecoded 断言：错误码只有 400、413 与 6801；成功时恰有一个结果，应答一定带 ID。
func FuzzParseDecoded(f *testing.F) {
	for _, s := range []string{
		`{"id":"1","method":"thing.property.post","params":{}}`, `{"method":"thing.property.post","params":{}}`,
		`{"id":"1","method":"thing.property.set","code":200}`, `{"id":"","method":"m","code":200}`, `{"code":200}`, `1`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, element []byte) {
		d, err := ParseDecoded(element)
		if err != nil {
			checkError(t, err, CodeBadRequest, CodeTooLarge, CodeScriptFailed)
			return
		}
		if (d.Request == nil) == (d.Reply == nil) || (d.Reply != nil && d.Reply.ID == "") {
			t.Fatalf("结果不合法：%q → %+v", element, d)
		}
	})
}
