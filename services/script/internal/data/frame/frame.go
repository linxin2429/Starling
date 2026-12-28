// Package frame 定义服务与受限子进程间的二进制管道帧。先检查类型及大小，再分配内存。
package frame

import (
	"encoding/binary"
	"errors"
	"io"

	"github.com/linxin2429/Starling/services/script/internal/biz"
)

// Kind 是帧类型。每次请求只接受对应的一个响应。
type Kind byte

// 五种帧的传输顺序见 script 设计第 6.2 节。
const (
	Ready Kind = iota + 1
	Load
	Loaded
	Run
	Result
)

const (
	headerSize = 5
	// 前 40 字节保留产品脚本键布局，规则另编码来源、版本、节点和摘要。草稿全零。
	keySize    = 16 + 16 + 8 + 1 + 16 + 32 + 32
	timeSize   = 8 + 8
	runSize    = 1 + 2
	resultSize = timeSize + 2
)

// ErrInvalid 表示帧格式非法，管道随之废弃。
var ErrInvalid = errors.New("script: 执行子进程帧无效")

// Frame 的 Body 独占读取时分配的缓冲区。
type Frame struct {
	Kind Kind
	Body []byte
}

func (k Kind) valid(n int) bool {
	switch k {
	case Ready:
		return n > 0 && n <= 256
	case Load:
		return n > keySize && n <= keySize+biz.MaxSource
	case Loaded:
		return n >= timeSize && n <= timeSize+biz.MaxMessage
	case Run:
		return n >= runSize && n <= runSize+biz.MaxTopic+biz.MaxPayload
	case Result:
		return n >= resultSize && n <= resultSize+biz.MaxPayload
	default:
		return false
	}
}

// Read 读取一个完整帧。只有在帧边界关闭管道才返回 io.EOF。
func Read(r io.Reader) (Frame, error) {
	var h [headerSize]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return Frame{}, err
	}
	k, n := Kind(h[0]), int(binary.BigEndian.Uint32(h[1:]))
	if !k.valid(n) {
		return Frame{}, ErrInvalid
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		if errors.Is(err, io.EOF) {
			return Frame{}, io.ErrUnexpectedEOF
		}
		return Frame{}, err
	}
	return Frame{Kind: k, Body: b}, nil
}

// Write 写入头部和正文。小帧合并为一次管道写入，避免每条消息多次唤醒子进程。
func (f Frame) Write(w io.Writer) error {
	if !f.Kind.valid(len(f.Body)) {
		return ErrInvalid
	}
	h := make([]byte, headerSize, headerSize+len(f.Body))
	h[0] = byte(f.Kind)
	binary.BigEndian.PutUint32(h[1:], uint32(len(f.Body))) //nolint:gosec // 已核验各帧上限
	h = append(h, f.Body...)
	n, err := w.Write(h)
	if err == nil && n != len(h) {
		return io.ErrShortWrite
	}
	return err
}
