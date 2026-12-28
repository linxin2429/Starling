// Package chunk 实现 MQTT 文件分片下载的请求校验与二进制应答（设备协议 §8.5），由设备文件和 OTA 共用。
package chunk

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"strconv"

	"github.com/linxin2429/Starling/protocol/alink"
)

const (
	// MinSize 是可请求的最小分片字节数，最后一片的实际长度可以更小。
	MinSize = 256
	// MaxSize 是单个分片的字节上限。
	MaxSize = 128 << 10
	// DefaultSize 是请求中省略 size 时的分片字节数。
	DefaultSize = 64 << 10
	// MaxFileID 是文件标识的字节上限。
	MaxFileID = 64
	// MaxHeader 是应答 JSON 头的字节上限，不含开头的两个长度字节。
	MaxHeader = 1024
)

var (
	// ErrInvalidRequest 表示请求缺少字段或格式错误，应答 460。
	ErrInvalidRequest = errors.New("chunk: 下载参数格式错误")
	// ErrOutOfRange 表示偏移或分片大小越界，应答 6401。
	ErrOutOfRange = errors.New("chunk: 偏移或分片大小越界")
	// ErrInvalidFrame 表示应答的结构、范围或校验和不合法。
	ErrInvalidFrame = errors.New("chunk: 分片应答无效")
)

// Request 是 thing/file/download 的 params。文件的归属与有效性由提供文件的服务核实。
type Request struct {
	// FileID 是平台签发的文件标识。
	FileID string
	// Offset 是分片首字节在文件内的偏移。
	Offset int64
	// Size 是请求的分片字节数。
	Size int
}

// ParseRequest 解析下载请求中的 params，区分缺失、类型不符和数值越界。
func ParseRequest(params []byte) (Request, error) {
	var fields struct {
		FileID string         `json:"fileId"`
		Offset jsontext.Value `json:"offset"`
		Size   jsontext.Value `json:"size"`
	}
	if len(params) > alink.MaxPayloadBytes || json.Unmarshal(params, &fields) != nil ||
		fields.FileID == "" || len(fields.FileID) > MaxFileID {
		return Request{}, ErrInvalidRequest
	}
	offset, err := integer(fields.Offset)
	if err != nil {
		return Request{}, err
	}
	size := int64(DefaultSize)
	if fields.Size != nil {
		size, err = integer(fields.Size)
		if err != nil {
			return Request{}, err
		}
	}
	if offset < 0 || size < MinSize || size > MaxSize {
		return Request{}, ErrOutOfRange
	}
	return Request{FileID: fields.FileID, Offset: offset, Size: int(size)}, nil
}

func integer(raw jsontext.Value) (int64, error) {
	n, err := strconv.ParseInt(string(raw), 10, 64)
	if errors.Is(err, strconv.ErrRange) {
		return 0, ErrOutOfRange
	}
	if err != nil {
		return 0, ErrInvalidRequest
	}
	return n, nil
}

// Range 给出文件内实际应读的区间。用减法裁剪末片，避免 offset + size 溢出。
func (r Request) Range(length int64) (offset int64, size int, err error) {
	if r.Offset < 0 || r.Offset >= length || r.Size < MinSize || r.Size > MaxSize {
		return 0, 0, ErrOutOfRange
	}
	return r.Offset, int(min(int64(r.Size), length-r.Offset)), nil
}
