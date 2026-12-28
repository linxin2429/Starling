package chunk

import (
	"encoding/binary"
	"encoding/json/v2"
	"fmt"
	"hash/crc32"

	"github.com/linxin2429/Starling/protocol/alink"
)

// Reply 是一个完整的分片应答。成功时 Data 引用原始帧，使用期间不得修改原始帧。
type Reply struct {
	// ID 是请求的报文 ID，错误应答中可为空。
	ID string
	// Code 是设备错误码，成功为 200。
	Code alink.Code
	// Msg 是可选的排障说明。
	Msg string
	// FileID 是成功应答中的文件标识。
	FileID string
	// Offset 是分片在文件内的偏移。
	Offset int64
	// Size 是分片的实际字节数。
	Size int
	// Length 是完整文件的字节数。
	Length int64
	// Data 是通过 CRC-32 校验的分片数据。
	Data []byte
}

// 字段顺序也是编码顺序。空 ID 和偏移 0 都有合法取值，用指针区分缺席。
type header struct {
	ID   *string    `json:"id"`
	Code alink.Code `json:"code"`
	Msg  string     `json:"msg,omitempty"`
	Data *metadata  `json:"data,omitempty"`
}

type metadata struct {
	FileID string `json:"fileId"`
	Offset *int64 `json:"offset"`
	Size   int    `json:"size"`
	Length int64  `json:"fileLength"`
	CRC32  string `json:"crc32"`
}

// Encode 编码成功应答。数据必须与请求按完整文件长度裁剪后的区间一致。
func Encode(id string, r Request, length int64, data []byte) ([]byte, error) {
	offset, size, err := r.Range(length)
	if err != nil {
		return nil, err
	}
	if !alink.ValidID(id) || r.FileID == "" || len(r.FileID) > MaxFileID || len(data) != size {
		return nil, ErrInvalidFrame
	}
	meta := &metadata{FileID: r.FileID, Offset: &offset, Size: size, Length: length, CRC32: checksum(data)}
	return encode(header{ID: &id, Code: alink.CodeOK, Data: meta}, data)
}

// EncodeError 编码只有头的错误应答。无法取得请求 ID 时传空字符串。
func EncodeError(id string, code alink.Code, msg string) ([]byte, error) {
	if !validError(id, code) || len(msg) > MaxHeader {
		return nil, ErrInvalidFrame
	}
	return encode(header{ID: &id, Code: code, Msg: msg}, nil)
}

func validError(id string, code alink.Code) bool {
	// 设备协议 §4.4，平台只返回通用错误和领域错误。
	return (id == "" || alink.ValidID(id)) && (code >= 400 && code <= 599 || code >= 6000 && code <= 6999)
}

func checksum(data []byte) string {
	return fmt.Sprintf("%08x", crc32.ChecksumIEEE(data))
}

func encode(h header, data []byte) ([]byte, error) {
	raw, err := json.Marshal(h)
	n := len(raw)
	if err != nil || n > MaxHeader {
		return nil, ErrInvalidFrame
	}
	frame := make([]byte, 2+n+len(data))
	binary.BigEndian.PutUint16(frame, uint16(n))
	copy(frame[2:], raw)
	copy(frame[2+n:], data)
	return frame, nil
}

// Decode 检查头长、分片长度与范围、CRC-32。错误应答没有二进制数据。
// 调用方另须核对本次请求的 ID、文件标识、长度与偏移，下载完成后校验整个文件。
func Decode(frame []byte) (Reply, error) {
	if len(frame) < 2 {
		return Reply{}, ErrInvalidFrame
	}
	n := int(binary.BigEndian.Uint16(frame))
	if n > MaxHeader || len(frame) < 2+n {
		return Reply{}, ErrInvalidFrame
	}
	var h header
	if json.Unmarshal(frame[2:2+n], &h) != nil || h.ID == nil {
		return Reply{}, ErrInvalidFrame
	}
	data := frame[2+n : len(frame) : len(frame)]
	if h.Code != alink.CodeOK {
		if !validError(*h.ID, h.Code) || h.Data != nil || len(data) != 0 {
			return Reply{}, ErrInvalidFrame
		}
		return Reply{ID: *h.ID, Code: h.Code, Msg: h.Msg}, nil
	}
	m := h.Data
	if !alink.ValidID(*h.ID) || m == nil || !m.valid(data) {
		return Reply{}, ErrInvalidFrame
	}
	return Reply{
		ID: *h.ID, Code: h.Code, Msg: h.Msg, FileID: m.FileID, Offset: *m.Offset,
		Size: m.Size, Length: m.Length, Data: data,
	}, nil
}

func (m *metadata) valid(data []byte) bool {
	if m.FileID == "" || len(m.FileID) > MaxFileID || m.Offset == nil || *m.Offset < 0 || *m.Offset >= m.Length {
		return false
	}
	if m.Size != len(data) || m.Size <= 0 || m.Size > MaxSize {
		return false
	}
	remaining := m.Length - *m.Offset
	return int64(m.Size) <= remaining && (m.Size >= MinSize || int64(m.Size) == remaining) && m.CRC32 == checksum(data)
}
