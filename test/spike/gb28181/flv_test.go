package gb28181

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// flvBuilder 生成测试用 FLV 字节流。
type flvBuilder struct{ buf bytes.Buffer }

func newFLV(flags byte) *flvBuilder {
	b := &flvBuilder{}
	b.buf.Write([]byte{'F', 'L', 'V', 1, flags, 0, 0, 0, 9, 0, 0, 0, 0})
	return b
}

func (b *flvBuilder) tag(typ byte, ts uint32, body []byte) *flvBuilder {
	size := len(body)
	b.buf.Write([]byte{
		typ, byte(size >> 16), byte(size >> 8), byte(size),
		byte(ts >> 16), byte(ts >> 8), byte(ts), byte(ts >> 24), 0, 0, 0,
	})
	b.buf.Write(body)
	var prev [4]byte
	binary.BigEndian.PutUint32(prev[:], uint32(size+flvTagHeaderLen))
	b.buf.Write(prev[:])
	return b
}

func (b *flvBuilder) bytes() []byte { return b.buf.Bytes() }

func sampleFLV() []byte {
	return newFLV(0x05).
		tag(FLVTagScript, 0, []byte{2, 0, 10}).
		tag(FLVTagVideo, 0, []byte{0x17, 0x00, 0, 0, 0}).          // AVC 序列头
		tag(FLVTagAudio, 0, []byte{0x72, 0xd5}).                   // G.711A
		tag(FLVTagVideo, 40, []byte{0x17, 0x01, 0, 0, 0, 1, 2}).   // 关键帧
		tag(FLVTagVideo, 80, []byte{0x27, 0x01, 0, 0, 0, 1}).      // 非关键帧
		tag(FLVTagVideo, 0x01000000, []byte{0x90, 'h', 'v', 'c'}). // 扩展头
		tag(FLVTagVideo, 120, nil).
		bytes()
}

func TestFLVReader(t *testing.T) {
	t.Parallel()
	r, err := NewFLVReader(bytes.NewReader(sampleFLV()))
	require.NoError(t, err)
	assert.True(t, r.HasAudio())
	assert.True(t, r.HasVideo())
	var stats FLVStats
	var tags []FLVTag
	for {
		tag, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		tags = append(tags, tag)
		stats.Add(tag)
	}
	require.Len(t, tags, 7)
	assert.True(t, tags[1].AVCSeqHeader)
	assert.True(t, tags[3].KeyFrame)
	assert.Equal(t, uint32(0x01000000), tags[5].Timestamp)
	assert.Equal(t, FLVStats{
		VideoTags: 5, AudioTags: 1, KeyFrames: 2, SeqHeader: true, VideoCodec: FLVCodecAVC, AudioFormat: 7,
		LastVideoStamp: 120,
	}, stats)
	assert.True(t, stats.Playable())
	assert.False(t, (&FLVStats{SeqHeader: true}).Playable())
}

func TestFLVReaderErrors(t *testing.T) {
	t.Parallel()
	good := sampleFLV()
	badPrev := bytes.Clone(good)
	badPrev[len(badPrev)-1]++
	huge := newFLV(1).bytes()
	huge = append(huge, FLVTagVideo, 0xff, 0xff, 0xff, 0, 0, 0, 0, 0, 0, 0)
	tests := []struct {
		name       string
		data       []byte
		headerFail bool
	}{
		{name: "short header", data: []byte("FLV"), headerFail: true},
		{name: "bad signature", data: append([]byte("FLX"), good[3:]...), headerFail: true},
		{
			name: "bad offset", data: append(append([]byte{}, good[:8]...), append([]byte{10}, good[9:]...)...),
			headerFail: true,
		},
		{name: "truncated tag header", data: good[:15]},
		{name: "truncated tag body", data: good[:30]},
		{name: "bad previous size", data: badPrev},
		{name: "tag too large", data: huge},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r, err := NewFLVReader(bytes.NewReader(tt.data))
			if tt.headerFail {
				require.ErrorIs(t, err, ErrFLV)
				return
			}
			require.NoError(t, err)
			for {
				_, err = r.Next()
				if err != nil {
					break
				}
			}
			require.ErrorIs(t, err, ErrFLV)
		})
	}
}

func FuzzFLVReader(f *testing.F) {
	f.Add(sampleFLV())
	f.Add(newFLV(1).bytes())
	f.Fuzz(func(t *testing.T, data []byte) {
		r, err := NewFLVReader(bytes.NewReader(data))
		if err != nil {
			require.ErrorIs(t, err, ErrFLV)
			return
		}
		// 每个标签至少消耗 15 字节，因此标签数有上界，循环必然结束。
		for range len(data)/15 + 1 {
			tag, err := r.Next()
			if err != nil {
				if !errors.Is(err, io.EOF) {
					require.ErrorIs(t, err, ErrFLV)
				}
				return
			}
			require.LessOrEqual(t, tag.Size, len(data))
		}
		_, err = r.Next()
		require.Error(t, err)
	})
}
