package gb28181

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// FLV 标签类型与编码常量（Adobe FLV v10.1 规范）。
const (
	FLVTagAudio  = 8
	FLVTagVideo  = 9
	FLVTagScript = 18

	// FLVCodecAVC 是 H.264 的视频编码 ID。
	FLVCodecAVC = 7
	// FLVCodecHEVC 是国内常见扩展中 H.265 的视频编码 ID。
	FLVCodecHEVC = 12

	flvHeaderLen    = 9
	flvTagHeaderLen = 11
	// flvMaxTagSize 是单个标签数据的上限（FLV 规范的 DataSize 为 24 位，这里收紧到 4MiB）。
	flvMaxTagSize = 4 << 20
	flvKeyFrame   = 1
	avcSeqHeader  = 0
	flvExHeader   = 0x80
)

// ErrFLV 表示 FLV 数据不合法。
var ErrFLV = errors.New("gb28181: invalid flv")

// FLVTag 是一个 FLV 标签的摘要（不保留负载）。
type FLVTag struct {
	Type      byte
	Size      int
	Timestamp uint32
	// 视频标签字段。
	VideoCodec   byte
	KeyFrame     bool
	AVCSeqHeader bool
	// 音频标签字段（SoundFormat，7 为 G.711A，10 为 AAC）。
	AudioFormat byte
}

// FLVReader 逐个读取 FLV 标签，用于验证 HTTP-FLV 播放数据是否可解码。
type FLVReader struct {
	r        *bufio.Reader
	hasAudio bool
	hasVideo bool
	buf      []byte
}

// NewFLVReader 读取并校验 FLV 文件头。
func NewFLVReader(r io.Reader) (*FLVReader, error) {
	br := bufio.NewReader(r)
	head := make([]byte, flvHeaderLen+4)
	if _, err := io.ReadFull(br, head); err != nil {
		return nil, fmt.Errorf("%w: read header: %w", ErrFLV, err)
	}
	if string(head[:3]) != "FLV" || head[3] != 1 {
		return nil, fmt.Errorf("%w: bad signature", ErrFLV)
	}
	if off := binary.BigEndian.Uint32(head[5:9]); off != flvHeaderLen {
		return nil, fmt.Errorf("%w: unsupported data offset %d", ErrFLV, off)
	}
	return &FLVReader{r: br, hasAudio: head[4]&0x04 != 0, hasVideo: head[4]&0x01 != 0}, nil
}

// HasAudio 返回文件头是否声明了音频。
func (f *FLVReader) HasAudio() bool { return f.hasAudio }

// HasVideo 返回文件头是否声明了视频。
func (f *FLVReader) HasVideo() bool { return f.hasVideo }

// Next 读取下一个标签。流结束时返回 io.EOF。
func (f *FLVReader) Next() (FLVTag, error) {
	head := make([]byte, flvTagHeaderLen)
	if _, err := io.ReadFull(f.r, head); err != nil {
		if errors.Is(err, io.EOF) {
			return FLVTag{}, io.EOF
		}
		return FLVTag{}, fmt.Errorf("%w: read tag header: %w", ErrFLV, err)
	}
	tag := FLVTag{
		Type:      head[0] & 0x1f,
		Size:      int(head[1])<<16 | int(head[2])<<8 | int(head[3]),
		Timestamp: uint32(head[7])<<24 | uint32(head[4])<<16 | uint32(head[5])<<8 | uint32(head[6]),
	}
	if tag.Size > flvMaxTagSize {
		return FLVTag{}, fmt.Errorf("%w: tag too large (%d bytes)", ErrFLV, tag.Size)
	}
	if cap(f.buf) < tag.Size+4 {
		f.buf = make([]byte, tag.Size+4)
	}
	data := f.buf[:tag.Size+4]
	if _, err := io.ReadFull(f.r, data); err != nil {
		return FLVTag{}, fmt.Errorf("%w: read tag body: %w", ErrFLV, err)
	}
	if prev := binary.BigEndian.Uint32(data[tag.Size:]); int(prev) != tag.Size+flvTagHeaderLen {
		return FLVTag{}, fmt.Errorf("%w: previous tag size %d mismatch", ErrFLV, prev)
	}
	parseTagBody(&tag, data[:tag.Size])
	return tag, nil
}

func parseTagBody(tag *FLVTag, body []byte) {
	if len(body) == 0 {
		return
	}
	switch tag.Type {
	case FLVTagVideo:
		tag.KeyFrame = (body[0]>>4)&0x07 == flvKeyFrame
		if body[0]&flvExHeader != 0 {
			// Enhanced RTMP：编码由 FourCC 表示，这里只记录为扩展头，不再细分。
			return
		}
		tag.VideoCodec = body[0] & 0x0f
		if (tag.VideoCodec == FLVCodecAVC || tag.VideoCodec == FLVCodecHEVC) && len(body) > 1 {
			tag.AVCSeqHeader = body[1] == avcSeqHeader
		}
	case FLVTagAudio:
		tag.AudioFormat = body[0] >> 4
	}
}

// FLVStats 汇总读取到的标签。
type FLVStats struct {
	VideoTags      int
	AudioTags      int
	KeyFrames      int
	SeqHeader      bool
	VideoCodec     byte
	AudioFormat    byte
	LastVideoStamp uint32
}

// Add 把一个标签计入统计。
func (s *FLVStats) Add(tag FLVTag) {
	switch tag.Type {
	case FLVTagVideo:
		s.VideoTags++
		s.LastVideoStamp = tag.Timestamp
		if tag.VideoCodec != 0 {
			s.VideoCodec = tag.VideoCodec
		}
		if tag.AVCSeqHeader {
			s.SeqHeader = true
		} else if tag.KeyFrame {
			s.KeyFrames++
		}
	case FLVTagAudio:
		s.AudioTags++
		s.AudioFormat = tag.AudioFormat
	}
}

// Playable 判断是否已经具备播放条件：收到解码参数（序列头）且至少一个关键帧。
func (s *FLVStats) Playable() bool { return s.SeqHeader && s.KeyFrames > 0 }
