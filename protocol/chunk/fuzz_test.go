package chunk

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"math"
	"testing"

	"github.com/linxin2429/Starling/protocol/alink"
)

func FuzzParseRequest(f *testing.F) {
	f.Add([]byte(`{"fileId":"fw-1","offset":0}`))
	f.Add([]byte(`{"fileId":"cfg-1","offset":42,"size":131072}`))
	f.Add([]byte(`{"fileId":"cfg-1","offset":-1,"size":null}`))
	f.Add([]byte(`{"fileId":"cfg-1","offset":9223372036854775807}`))
	f.Fuzz(func(t *testing.T, params []byte) {
		r, err := ParseRequest(params)
		if err != nil {
			if !errors.Is(err, ErrInvalidRequest) && !errors.Is(err, ErrOutOfRange) {
				t.Errorf("非协议错误：%v", err)
			}
			return
		}
		if r.FileID == "" || len(r.FileID) > MaxFileID || r.Offset < 0 || r.Size < MinSize || r.Size > MaxSize {
			t.Fatalf("取得非法请求：%+v", r)
		}
		b, err := json.Marshal(map[string]any{"fileId": r.FileID, "offset": r.Offset, "size": r.Size})
		if err != nil {
			t.Fatal(err)
		}
		if again, err := ParseRequest(b); err != nil || again != r {
			t.Fatalf("请求往返失败：%+v，%v", again, err)
		}
		if r.Offset < math.MaxInt64 {
			offset, size, err := r.Range(math.MaxInt64)
			if err != nil || offset != r.Offset || size <= 0 || size > r.Size || int64(size) > math.MaxInt64-r.Offset {
				t.Fatalf("分片范围错误：%d，%d，%v", offset, size, err)
			}
		}
	})
}

func FuzzDecode(f *testing.F) {
	f.Add(frame(headerV1, []byte("123456789")))
	f.Add(frame(headerV3, nil))
	f.Add(frame(headerV4, nil))
	f.Add([]byte{0xff, 0xff})
	f.Fuzz(func(t *testing.T, raw []byte) {
		reply, err := Decode(raw)
		if err != nil {
			if !errors.Is(err, ErrInvalidFrame) {
				t.Errorf("非协议错误：%v", err)
			}
			return
		}
		var encoded []byte
		if reply.Code == alink.CodeOK {
			r := Request{FileID: reply.FileID, Offset: reply.Offset, Size: max(MinSize, reply.Size)}
			encoded, err = Encode(reply.ID, r, reply.Length, reply.Data)
		} else {
			encoded, err = EncodeError(reply.ID, reply.Code, reply.Msg)
		}
		if err != nil || len(encoded) > 2+MaxHeader+MaxSize {
			t.Fatalf("合法应答无法重编码：%v", err)
		}
		again, err := Decode(encoded)
		if err != nil || again.ID != reply.ID || again.Code != reply.Code || again.FileID != reply.FileID || again.Size != reply.Size || again.Length != reply.Length || again.Offset != reply.Offset || !bytes.Equal(again.Data, reply.Data) {
			t.Fatalf("应答往返失败：%+v，%v", again, err)
		}
	})
}
