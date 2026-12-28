package frame

import (
	"encoding/binary"
	"time"
	"unicode/utf8"

	"github.com/linxin2429/Starling/services/script/internal/biz"
)

// NewLoad 将草稿的缓存键设为全零，标识不使用编译缓存。
func NewLoad(key *biz.Key, src biz.Source) Frame {
	b := make([]byte, keySize, keySize+len(src.Code))
	if key != nil {
		copy(b[:16], key.TenantID[:])
		if key.IsRule() {
			copy(b[16:32], key.RuleID[:])
			b[40] = 1
			copy(b[41:57], key.VersionID[:])
			copy(b[57:89], key.NodeID)
			copy(b[89:], key.SourceSHA256[:])
		} else {
			copy(b[16:32], key.ProductID[:])
			binary.BigEndian.PutUint64(b[32:], uint64(key.Version)) //nolint:gosec // 版本已由接口检查为正数
		}
	}
	return Frame{Kind: Load, Body: append(b, src.Code...)}
}

// Source 返回缓存键与待编译的代码。
func (f Frame) Source() (string, string, error) {
	b := f.Body
	if f.Kind != Load || !f.Kind.valid(len(b)) || !utf8.Valid(b[keySize:]) {
		return "", "", ErrInvalid
	}
	key := string(b[:keySize])
	if [keySize]byte(b) == [keySize]byte{} {
		key = ""
	}
	return key, string(b[keySize:]), nil
}

// NewRun 只传脚本入口需要的参数。
func NewRun(fn biz.Function, in biz.Input) Frame {
	b := make([]byte, runSize, runSize+len(in.Topic)+len(in.Data))
	b[0] = byte(fn)
	binary.BigEndian.PutUint16(b[1:], uint16(len(in.Topic))) //nolint:gosec // topic 由请求校验限制到 256 字节
	b = append(b, in.Topic...)
	return Frame{Kind: Run, Body: append(b, in.Data...)}
}

// Input 拆分入口、Topic 与原始报文。
func (f Frame) Input() (biz.Function, biz.Input, error) {
	b := f.Body
	if f.Kind != Run || !f.Kind.valid(len(b)) {
		return 0, biz.Input{}, ErrInvalid
	}
	fn, n := biz.Function(b[0]), int(binary.BigEndian.Uint16(b[1:]))
	b = b[runSize:]
	if fn == biz.RuleTransform && n != 0 {
		return 0, biz.Input{}, ErrInvalid
	}
	if fn < biz.Decode || fn > biz.RuleTransform || n > biz.MaxTopic || n > len(b) ||
		len(b)-n > biz.MaxPayload || !utf8.Valid(b[:n]) {
		return 0, biz.Input{}, ErrInvalid
	}
	return fn, biz.Input{Topic: string(b[:n]), Data: b[n:]}, nil
}

// Timing 是执行子进程内的墙钟与进程 CPU 耗时。
type Timing struct {
	Wall, CPU time.Duration
}

func (t Timing) encode() []byte {
	b := binary.BigEndian.AppendUint64(nil, uint64(max(t.Wall, 0)))
	return binary.BigEndian.AppendUint64(b, uint64(max(t.CPU, 0)))
}

// NewLoaded 在编译成功时只含计时信息，否则附带平台生成的错误。
func NewLoaded(t Timing, message string) Frame {
	return Frame{Kind: Loaded, Body: append(t.encode(), message...)}
}

// NewResult 把三个已定义的入口编码为位图。
func NewResult(t Timing, r biz.Result) Frame {
	var bits byte
	for _, fn := range r.Implemented {
		bits |= 1 << (fn - 1)
	}
	b := append(t.encode(), byte(r.Status), bits)
	if r.Status == biz.OK {
		b = append(b, r.Data...)
	} else {
		b = append(b, r.Message...)
	}
	return Frame{Kind: Result, Body: b}
}

// Response 在父进程复核耗时、状态、入口位图、错误说明与输出长度。
func (f Frame) Response(want Kind) (Timing, biz.Result, error) {
	if f.Kind != want || (want != Loaded && want != Result) || !f.Kind.valid(len(f.Body)) {
		return Timing{}, biz.Result{}, ErrInvalid
	}
	b := f.Body
	t := Timing{
		Wall: time.Duration(binary.BigEndian.Uint64(b[:8])), //nolint:gosec // 下方拒绝负数
		CPU:  time.Duration(binary.BigEndian.Uint64(b[8:])), //nolint:gosec // 下方拒绝负数
	}
	if t.Wall < 0 || t.CPU < 0 {
		return Timing{}, biz.Result{}, ErrInvalid
	}
	b = b[timeSize:]
	if want == Loaded {
		if !utf8.Valid(b) {
			return Timing{}, biz.Result{}, ErrInvalid
		}
		return t, biz.Result{Message: string(b)}, nil
	}
	r, err := decodeResult(b)
	r.Duration = t.Wall
	return t, r, err
}

func decodeResult(b []byte) (biz.Result, error) {
	r := biz.Result{Status: biz.Status(b[0])}
	if b[1] > 7 || r.Status < biz.OK || r.Status > biz.CompileFailed {
		return biz.Result{}, ErrInvalid
	}
	for fn := biz.Decode; fn <= biz.Transform; fn++ {
		if b[1]&(1<<(fn-1)) != 0 {
			r.Implemented = append(r.Implemented, fn)
		}
	}
	body := b[2:]
	if r.Status == biz.OK {
		r.Data = body
		return r, nil
	}
	if len(body) == 0 || len(body) > biz.MaxMessage || !utf8.Valid(body) {
		return biz.Result{}, ErrInvalid
	}
	r.Message = string(body)
	r.Reason = [...]string{
		"", "", biz.ReasonException, biz.ReasonTimeout,
		biz.ReasonInvalid, biz.ReasonTooLarge, "",
	}[r.Status]
	return r, nil
}
