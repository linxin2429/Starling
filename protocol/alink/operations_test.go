package alink

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"os"
	"testing"
)

// TestOperationsExamples 逐字节核对设备与平台共用的配置推送、影子文档和通知样例（协议 §6、§7.1）。
func TestOperationsExamples(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, method string
	}{
		{"config_push", "thing.config.push"},
		{"shadow_reply", "reply"},
		{"shadow_control", "control"},
		{"shadow_delta", "delta"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			b, err := os.ReadFile("testdata/" + tt.name + ".json")
			if err != nil {
				t.Fatal(err)
			}
			b = bytes.TrimSpace(b)
			var encoded []byte
			if tt.method == "reply" {
				reply, parseErr := ParseReply(b)
				if parseErr != nil || reply.Method != tt.method || reply.Code != CodeOK || reply.ID != "s-102" {
					t.Fatalf("影子应答错误：%+v，%v", reply, parseErr)
				}
				encoded, err = EncodeReply(reply)
			} else {
				req, parseErr := ParseRequest(b)
				if parseErr != nil || req.Method != tt.method || req.Timestamp.IsZero() || req.Version != "1.0" {
					t.Fatalf("通知错误：%+v，%v", req, parseErr)
				}
				if tt.method == "thing.config.push" {
					checkConfigExample(t, req.Params)
				}
				encoded, err = EncodeRequest(req)
			}
			if err != nil || !bytes.Equal(encoded, b) {
				t.Fatalf("重新编码后与样例不同：%q，%v", encoded, err)
			}
		})
	}
}

func checkConfigExample(t *testing.T, params []byte) {
	t.Helper()
	var config struct {
		ConfigID   string `json:"configId"`
		FileID     string `json:"fileId"`
		Size       int    `json:"configSize"`
		Sign       string `json:"sign"`
		SignMethod string `json:"signMethod"`
	}
	if err := json.Unmarshal(params, &config); err != nil {
		t.Fatal(err)
	}
	const payload = "123456789"
	sum := sha256.Sum256([]byte(payload))
	if config.ConfigID == "" || config.FileID != "cfg-"+config.ConfigID || config.Size != len(payload) ||
		config.SignMethod != "SHA256" || config.Sign != hex.EncodeToString(sum[:]) {
		t.Fatalf("配置元数据与协议样例不一致：%+v", config)
	}
}
