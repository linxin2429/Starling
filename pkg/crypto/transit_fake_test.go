package crypto

import (
	"bytes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
)

// fakeTransit 是内存中的 OpenBao Transit 模拟（http.RoundTripper），只实现本包用到的接口，不访问网络。
// derived 密钥按 HMAC(版本密钥, context) 派生，语义与真实 Transit 一致：context 不同则无法解密。
type fakeTransit struct {
	token string

	mu         sync.Mutex
	keys       map[string]*fakeTransitKey // 由 mu 保护
	failStatus int                        // 由 mu 保护：非 0 时所有请求返回该状态码
	failErr    error                      // 由 mu 保护：非 nil 时返回传输错误
	lastNS     string                     // 由 mu 保护：最近一次请求的命名空间头
}

type fakeTransitKey struct {
	typ      string
	derived  bool
	versions [][]byte
}

func newFakeTransit(token string) *fakeTransit {
	return &fakeTransit{token: token, keys: make(map[string]*fakeTransitKey)}
}

func (f *fakeTransit) client() *http.Client { return &http.Client{Transport: f} }

func (f *fakeTransit) setFailure(status int, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failStatus, f.failErr = status, err
}

func (f *fakeTransit) namespace() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastNS
}

func (f *fakeTransit) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastNS = req.Header.Get("X-Vault-Namespace")
	if f.failErr != nil {
		return nil, f.failErr
	}
	if f.failStatus != 0 {
		return respond(f.failStatus, map[string]any{"errors": []string{"injected"}}), nil
	}
	if req.Header.Get("X-Vault-Token") != f.token {
		return respond(http.StatusForbidden, map[string]any{"errors": []string{"permission denied"}}), nil
	}
	var body map[string]any
	if req.Body != nil {
		raw, _ := io.ReadAll(req.Body)
		_ = json.Unmarshal(raw, &body)
	}
	path := strings.TrimPrefix(req.URL.Path, "/v1/transit/")
	op, name, _ := strings.Cut(path, "/")
	if op == "datakey" {
		name = strings.TrimPrefix(name, "plaintext/")
	}
	name, sub, _ := strings.Cut(name, "/")
	status, data := f.handle(req.Method, op, name, sub, body)
	if status != http.StatusOK {
		return respond(status, map[string]any{"errors": []string{data.(string)}}), nil
	}
	if data == nil {
		return respond(http.StatusNoContent, nil), nil
	}
	return respond(status, map[string]any{"data": data}), nil
}

func (f *fakeTransit) handle(method, op, name, sub string, body map[string]any) (int, any) {
	k := f.keys[name]
	if op == "keys" {
		return f.handleKeys(method, name, sub, body)
	}
	if k == nil {
		return http.StatusBadRequest, "encryption key not found"
	}
	ctx, _ := base64.StdEncoding.DecodeString(str(body["context"]))
	if k.derived && len(ctx) == 0 {
		return http.StatusBadRequest, "missing 'context' for key derivation"
	}
	switch op {
	case "datakey":
		pt := RandomBytes(KeySize)
		return http.StatusOK, map[string]any{"plaintext": b64(pt), "ciphertext": f.encrypt(k, ctx, pt)}
	case "encrypt":
		pt, _ := base64.StdEncoding.DecodeString(str(body["plaintext"]))
		return http.StatusOK, map[string]any{"ciphertext": f.encrypt(k, ctx, pt)}
	case "decrypt":
		pt, err := f.decrypt(k, ctx, str(body["ciphertext"]))
		if err != nil {
			return http.StatusBadRequest, err.Error()
		}
		return http.StatusOK, map[string]any{"plaintext": b64(pt)}
	case "rewrap":
		pt, err := f.decrypt(k, ctx, str(body["ciphertext"]))
		if err != nil {
			return http.StatusBadRequest, err.Error()
		}
		return http.StatusOK, map[string]any{"ciphertext": f.encrypt(k, ctx, pt)}
	default:
		return http.StatusNotFound, "unsupported path"
	}
}

func (f *fakeTransit) handleKeys(method, name, sub string, body map[string]any) (int, any) {
	k := f.keys[name]
	switch {
	case method == http.MethodGet && k == nil:
		return http.StatusNotFound, ""
	case method == http.MethodGet:
		return http.StatusOK, map[string]any{"latest_version": len(k.versions), "derived": k.derived, "type": k.typ}
	case method == http.MethodPost && sub == "rotate" && k != nil:
		k.versions = append(k.versions, RandomBytes(KeySize))
		return http.StatusOK, nil
	case method == http.MethodPost && sub == "" && k == nil:
		derived, _ := body["derived"].(bool)
		f.keys[name] = &fakeTransitKey{typ: str(body["type"]), derived: derived, versions: [][]byte{RandomBytes(KeySize)}}
		return http.StatusOK, nil
	default:
		return http.StatusBadRequest, "bad keys request"
	}
}

func (f *fakeTransit) aead(k *fakeTransitKey, ver int, ctx []byte) cipher.AEAD {
	key := k.versions[ver-1]
	if k.derived {
		key = HMACSHA256(key, ctx)
	}
	a, _ := newAEAD(key)
	return a
}

func (f *fakeTransit) encrypt(k *fakeTransitKey, ctx, pt []byte) string {
	ver := len(k.versions)
	ct := seal(f.aead(k, ver, ctx), uint32(ver), pt, nil)
	return "vault:v" + strconv.Itoa(ver) + ":" + b64(ct)
}

func (f *fakeTransit) decrypt(k *fakeTransitKey, ctx []byte, s string) ([]byte, error) {
	rest, ok := strings.CutPrefix(s, "vault:v")
	if !ok {
		return nil, errors.New("invalid ciphertext: no prefix")
	}
	vs, enc, _ := strings.Cut(rest, ":")
	ver, err := strconv.Atoi(vs)
	if err != nil || ver < 1 || ver > len(k.versions) {
		return nil, errors.New("invalid key version")
	}
	ct, err := base64.StdEncoding.DecodeString(enc)
	if err != nil || len(ct) < headerSize+nonceSize+tagSize {
		return nil, errors.New("invalid ciphertext")
	}
	pt, err := open(f.aead(k, ver, ctx), ct, nil)
	if err != nil {
		return nil, errors.New("cipher: message authentication failed")
	}
	return pt, nil
}

func respond(status int, v any) *http.Response {
	var b []byte
	if v != nil {
		b, _ = json.Marshal(v)
	}
	return &http.Response{
		StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(bytes.NewReader(b)),
	}
}

func str(v any) string {
	s, _ := v.(string)
	return s
}
