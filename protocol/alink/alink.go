// Package alink 是设备报文的编解码（设备协议第 4 章）：请求与应答的结构、id、version、ts 与 sys.ack 的规则，
// 以及设备错误码。processor、command、设备 SDK 与模拟器共用。
//
// 解析只检查报文结构，不检查物模型（protocol/tsl）与 Topic（protocol/topic）。解析结果中的 Params 与 Data
// 引用传入的 payload，调用方不得在使用期间改写它。
package alink

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

const (
	// Version 是报文格式版本，缺省 version 的报文按它处理（§4.1、第 12 章）。
	Version = "1.0"
	// MaxPayloadBytes 是报文的长度上限（§4.7）。
	MaxPayloadBytes = 256 << 10
	// MaxExpandedFields 是单条属性事件（property/post、property/get_reply 与 batch/post 的每个采样组）中
	// 根属性与结构化取值内标量路径的总数上限（§4.7）。
	MaxExpandedFields = 8192
	// MaxIDBytes 是 id 的长度上限（§4.1）。
	MaxIDBytes = 64
	// MaxMethodBytes 是 method 的长度上限（§4.7）。
	MaxMethodBytes = 128
	// MaxDepth 是 JSON 嵌套深度上限（§4.7），对象与数组各计一层，含最外层对象。
	MaxDepth = 16
	// maxIntegerID 是整数 id 的上限 2^53−1（§4.1）。
	maxIntegerID = 1<<53 - 1
)

// Error 是报文结构错误，Code 为应答设备的错误码。
type Error struct {
	// Code 是设备错误码（§4.4）。
	Code Code
	// Message 是中文说明，不含报文内容。
	Message string
}

// Error 返回「alink: code: message」。
func (e *Error) Error() string {
	return "alink: " + strconv.Itoa(int(e.Code)) + ": " + e.Message
}

func fail(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// ErrInvalidTimestamp 表示没有携带时间戳，或无法解析为 Unix 毫秒（§4.6）。
var ErrInvalidTimestamp = errors.New("alink: 时间戳须为 Unix 毫秒整数或其十进制字符串")

// Timestamp 是报文中的时间戳（§4.6）。解析报文时只保留原文：无法解析的时间戳是否使整条报文失败，
// 由使用方按报文类型决定。零值表示没有携带。
type Timestamp struct{ raw string }

// NewTimestamp 返回 t 的 Unix 毫秒时间戳。
func NewTimestamp(t time.Time) Timestamp {
	return Timestamp{raw: strconv.FormatInt(t.UnixMilli(), 10)}
}

// ParseTimestamp 包装报文中时间戳字段的原始 JSON 值，例如属性的 time。
func ParseTimestamp(raw jsontext.Value) Timestamp { return Timestamp{raw: string(raw)} }

// IsZero 报告是否没有携带时间戳。
func (t Timestamp) IsZero() bool { return t.raw == "" }

// Millis 返回 Unix 毫秒。接受非负整数，以及兼容旧设备的十进制数字字符串；其他写法返回 ErrInvalidTimestamp。
func (t Timestamp) Millis() (int64, error) {
	s := t.raw
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		s = s[1 : len(s)-1]
	}
	if !isDigits(s) {
		return 0, ErrInvalidTimestamp
	}
	ms, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, ErrInvalidTimestamp
	}
	return ms, nil
}

// Request 是请求报文（§4.1），设备上行与平台下行使用同一结构。
type Request struct {
	// ID 是报文 ID。整数形式的 id 转为十进制字符串。
	ID string
	// Version 是报文格式版本。
	Version string
	// Timestamp 是报文时间。
	Timestamp Timestamp
	// Method 是方法名，没有携带时为空；平台以 Topic 为准，由调用方比较。
	Method string
	// Params 是业务参数的原始 JSON。
	Params jsontext.Value
	// NoReply 表示 sys.ack 为 0，不需要任何应答。
	NoReply bool
}

// Reply 是应答报文（§4.2）。
type Reply struct {
	// ID 与请求的 id 相同；平台无法取得请求 id 时为空字符串。
	ID string
	// Code 是结果码。
	Code Code
	// Method 只用于影子应答（reply）与透传编码，其他应答为空。
	Method string
	// Msg 是结果说明。
	Msg string
	// Data 是结果数据的原始 JSON，没有携带时为 nil。
	Data jsontext.Value
}

// ParseRequest 解析请求报文。失败时返回 *Error；此时返回值中的 ID 与 NoReply 仍是能够取得的值，供构造错误应答：
// 报文不是合法的 JSON 对象时 ID 为空、NoReply 为 false。
func ParseRequest(payload []byte) (Request, error) {
	f, err := scan(payload)
	r, reqErr := f.request()
	switch {
	case err != nil:
		return r, err
	case reqErr != nil:
		return r, reqErr
	case r.ID == "":
		return r, fail(CodeBadRequest, "缺少 id")
	default:
		return r, nil
	}
}

// ParseReply 解析应答报文。缺少 id 或 code 时返回 *Error。id 可以是空字符串：平台无法取得请求 id 时这样应答；
// 处理设备应答时，调用方须拒绝空的 ID。
func ParseReply(payload []byte) (Reply, error) {
	f, err := scan(payload)
	if err != nil {
		return Reply{}, err
	}
	return f.reply()
}

// Decoded 是解析脚本输出中的一个元素（§10.3）：应答或请求，恰有一个不为 nil。
type Decoded struct {
	// Request 是请求元素，ID 可以为空。
	Request *Request
	// Reply 是应答元素。
	Reply *Reply
}

// ParseDecoded 解析脚本输出中的一个元素。带 code 的元素按应答处理，其余按请求处理。元素不是对象、缺少 method，
// 或应答缺少 id 时，责任在脚本，错误码为 CodeScriptFailed；其他错误与设备直接发送该 JSON 时相同。
func ParseDecoded(element []byte) (Decoded, error) {
	f, err := scan(element)
	if err != nil {
		if err.Code == CodeBadRequest {
			err.Code = CodeScriptFailed
		}
		return Decoded{}, err
	}
	if f.method.Kind() != '"' {
		return Decoded{}, fail(CodeScriptFailed, "脚本输出缺少 method")
	}
	if f.code != nil {
		if f.id == nil || string(f.id) == `""` {
			return Decoded{}, fail(CodeScriptFailed, "脚本输出的应答缺少 id")
		}
		r, err := f.reply()
		if err != nil {
			return Decoded{}, err
		}
		return Decoded{Reply: &r}, nil
	}
	r, reqErr := f.request()
	if reqErr != nil {
		return Decoded{}, reqErr
	}
	return Decoded{Request: &r}, nil
}

// EncodeRequest 编码请求报文，字段次序固定。Version 为空时填 Version 常量，Params 为空时填 {}；没有 Timestamp、
// Method 时不写对应字段，NoReply 为 false 时不写 sys（默认需要应答）。
func EncodeRequest(r Request) ([]byte, error) {
	if !ValidID(r.ID) {
		return nil, fail(CodeBadRequest, "id 须为 1～%d 个字母、数字或 _-", MaxIDBytes)
	}
	if r.Version == "" {
		r.Version = Version
	}
	e := newEncoder()
	e.str("id", r.ID)
	e.str("version", r.Version)
	if !r.Timestamp.IsZero() {
		e.raw("ts", jsontext.Value(r.Timestamp.raw))
	}
	if r.Method != "" {
		e.str("method", r.Method)
	}
	e.object("params", r.Params)
	if r.NoReply {
		e.raw("sys", jsontext.Value(`{"ack":0}`))
	}
	return e.done()
}

// EncodeReply 编码应答报文，字段次序固定。成功且 Msg 为空时填 success，Data 为空时填 {}。
func EncodeReply(r Reply) ([]byte, error) {
	if r.Msg == "" && r.Code == CodeOK {
		r.Msg = "success"
	}
	e := newEncoder()
	e.str("id", r.ID)
	if r.Method != "" {
		e.str("method", r.Method)
	}
	e.raw("code", jsontext.Value(strconv.Itoa(int(r.Code))))
	if r.Msg != "" {
		e.str("msg", r.Msg)
	}
	e.object("data", r.Data)
	return e.done()
}

// fields 是报文最外层已知字段的原始值，没有携带的为 nil。未知字段忽略（§4.10）。
type fields struct {
	id, version, ts, method, params, sys, code, msg, data jsontext.Value
}

// scan 检查报文是不超过上限的单个 JSON 对象，没有重复键，并取出已知字段。嵌套过深时仍返回已取得的字段。
func scan(payload []byte) (fields, *Error) {
	var f fields
	if len(payload) > MaxPayloadBytes {
		return f, fail(CodeTooLarge, "报文 %d 字节，超过上限 %d", len(payload), MaxPayloadBytes)
	}
	var tooDeep *Error
	if d := JSONDepth(payload); d > MaxDepth {
		tooDeep = fail(CodeTooLarge, "嵌套超过上限 %d 层", MaxDepth)
	}
	// 解码器拒绝语法错误、重复键与非法 UTF-8；错误文本可能含键名，因此不带入 Message
	dec := jsontext.NewDecoder(bytes.NewReader(payload))
	if dec.PeekKind() != '{' {
		if tooDeep != nil {
			return f, tooDeep
		}
		return f, fail(CodeBadRequest, "报文不是 JSON 对象")
	}
	if !f.read(dec, payload) {
		if tooDeep != nil {
			return fields{}, tooDeep
		}
		return fields{}, fail(CodeBadRequest, "报文不是合法的 JSON，或含有重复的键")
	}
	return f, tooDeep
}

// read 读取整个对象，报告是否合法且其后没有多余内容。
func (f *fields) read(dec *jsontext.Decoder, payload []byte) bool {
	if _, err := dec.ReadToken(); err != nil {
		return false
	}
	for dec.PeekKind() != '}' {
		name, err := dec.ReadToken()
		if err != nil {
			return false
		}
		dst := f.field(name.String())
		v, err := dec.ReadValue()
		if err != nil {
			return false
		}
		if dst != nil { // v 在下次读取后失效，改为引用 payload 中的同一段
			end := int(dec.InputOffset())
			*dst = payload[end-len(v) : end : end]
		}
	}
	if _, err := dec.ReadToken(); err != nil {
		return false
	}
	_, err := dec.ReadToken()
	return errors.Is(err, io.EOF)
}

func (f *fields) field(name string) *jsontext.Value {
	switch name {
	case "id":
		return &f.id
	case "version":
		return &f.version
	case "ts":
		return &f.ts
	case "method":
		return &f.method
	case "params":
		return &f.params
	case "sys":
		return &f.sys
	case "code":
		return &f.code
	case "msg":
		return &f.msg
	case "data":
		return &f.data
	default:
		return nil
	}
}

// request 解释请求字段。出错时仍返回已取得的 ID 与 NoReply。没有携带 id 不在此处报错。
func (f *fields) request() (Request, *Error) {
	r := Request{Version: Version, Timestamp: ParseTimestamp(f.ts), Params: f.params}
	var idErr, ackErr, err *Error
	r.ID, idErr = parseID(f.id)
	r.NoReply, ackErr = parseAck(f.sys)
	if idErr != nil {
		return r, idErr
	}
	if f.version != nil {
		if r.Version, err = parseVersion(f.version); err != nil {
			return r, err
		}
	}
	if r.Method, err = parseMethod(f.method); err != nil {
		return r, err
	}
	if ackErr != nil {
		return r, ackErr
	}
	if f.params == nil {
		return r, fail(CodeBadRequest, "缺少 params")
	}
	return r, nil
}

func (f *fields) reply() (Reply, error) {
	if f.id == nil || f.code == nil {
		return Reply{}, fail(CodeBadRequest, "应答缺少 id 或 code")
	}
	r := Reply{Data: f.data}
	var err *Error
	if string(f.id) != `""` {
		if r.ID, err = parseID(f.id); err != nil {
			return Reply{}, err
		}
	}
	if r.Method, err = parseMethod(f.method); err != nil {
		return Reply{}, err
	}
	code, convErr := strconv.ParseInt(string(f.code), 10, 32) // 只接受整数写法，1e2、2.0 与字符串都不接受
	if convErr != nil {
		return Reply{}, fail(CodeBadRequest, "code 须为整数")
	}
	r.Code = Code(code)
	r.Msg, _ = unquote(f.msg) // 说明文字只供排障，类型不对时忽略，不影响处理结果
	return r, nil
}

func parseID(raw jsontext.Value) (string, *Error) {
	if raw == nil {
		return "", nil
	}
	if s, ok := unquote(raw); ok {
		if len(s) > MaxIDBytes {
			return "", fail(CodeTooLarge, "id 超过上限 %d 字节", MaxIDBytes)
		}
		if ValidID(s) {
			return s, nil
		}
	} else if s = string(raw); isDigits(s) {
		if n, err := strconv.ParseInt(s, 10, 64); err == nil && n <= maxIntegerID {
			return s, nil
		}
	}
	return "", fail(CodeBadRequest, "id 须为 1～%d 个字母、数字或 _-，或不超过 2^53−1 的非负整数", MaxIDBytes)
}

func parseVersion(raw jsontext.Value) (string, *Error) {
	s, ok := unquote(raw)
	if major, _, _ := strings.Cut(s, "."); !ok || major != "1" {
		return "", fail(CodeBadRequest, "不支持的 version")
	}
	return s, nil
}

func parseMethod(raw jsontext.Value) (string, *Error) {
	if raw == nil {
		return "", nil
	}
	s, ok := unquote(raw)
	switch {
	case !ok:
		return "", fail(CodeBadRequest, "method 须为字符串")
	case len(s) > MaxMethodBytes:
		return "", fail(CodeTooLarge, "method 超过上限 %d 字节", MaxMethodBytes)
	default:
		return s, nil
	}
}

// parseAck 解析 sys.ack，返回是否不需要应答。取值只能是 0 或 1。
func parseAck(raw jsontext.Value) (bool, *Error) {
	if raw == nil {
		return false, nil
	}
	bad := fail(CodeBadRequest, "sys 须为对象，sys.ack 须为 0 或 1")
	dec := jsontext.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.ReadToken(); err != nil || tok.Kind() != '{' {
		return false, bad
	}
	for dec.PeekKind() != '}' {
		name, err := dec.ReadToken()
		if err != nil {
			return false, bad
		}
		isAck := name.String() == "ack"
		v, err := dec.ReadValue()
		if err != nil {
			return false, bad
		}
		if !isAck {
			continue
		}
		switch string(v) {
		case "0":
			return true, nil
		case "1":
			return false, nil
		default:
			return false, bad
		}
	}
	return false, nil
}

// JSONDepth 返回 JSON 文本的最大嵌套深度，不检查语法。对象与数组各计一层。
func JSONDepth(b []byte) int {
	var cur, maxDepth int
	for i := 0; i < len(b); i++ {
		switch b[i] {
		case '{', '[':
			cur++
			maxDepth = max(maxDepth, cur)
		case '}', ']':
			cur--
		case '"':
			for i++; i < len(b) && b[i] != '"'; i++ {
				if b[i] == '\\' {
					i++
				}
			}
		default:
		}
	}
	return maxDepth
}

// unquote 返回 JSON 字符串的值；raw 不是字符串时 ok 为 false。
func unquote(raw jsontext.Value) (s string, ok bool) {
	if raw.Kind() != '"' {
		return "", false
	}
	b, err := jsontext.AppendUnquote(nil, raw)
	return string(b), err == nil
}

// ValidID 判断字符串是否符合报文 ID 的长度与字符集限制（设备协议 §4.1）。
func ValidID(s string) bool {
	if s == "" || len(s) > MaxIDBytes {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// encoder 按写入次序输出一个 JSON 对象，记住第一个错误。
type encoder struct {
	buf bytes.Buffer
	enc *jsontext.Encoder
	err error
}

func newEncoder() *encoder {
	e := &encoder{}
	e.enc = jsontext.NewEncoder(&e.buf)
	e.token(jsontext.BeginObject)
	return e
}

func (e *encoder) token(t jsontext.Token) {
	if e.err == nil {
		e.err = e.enc.WriteToken(t)
	}
}

func (e *encoder) str(name, value string) {
	e.token(jsontext.String(name))
	e.token(jsontext.String(value))
}

func (e *encoder) raw(name string, value jsontext.Value) {
	e.token(jsontext.String(name))
	if e.err == nil {
		e.err = e.enc.WriteValue(value)
	}
}

// object 写入 value，为空时写入 {}。
func (e *encoder) object(name string, value jsontext.Value) {
	if len(value) == 0 {
		value = jsontext.Value(`{}`)
	}
	e.raw(name, value)
}

func (e *encoder) done() ([]byte, error) {
	e.token(jsontext.EndObject)
	if e.err != nil {
		return nil, fmt.Errorf("alink: 编码报文: %w", e.err)
	}
	return bytes.TrimRight(e.buf.Bytes(), "\n"), nil
}
