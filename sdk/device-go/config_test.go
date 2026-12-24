package device

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"strings"
	"testing"
	"time"
)

func TestConfig(t *testing.T) {
	bad := Config{ProtocolVersion: "4.1", KeepAlive: 42 * time.Millisecond, ReceiveMaximum: 1025, MaxInflight: 257}
	_, err := New(bad)
	for _, name := range []string{"Endpoints", "KeepAlive", "ReceiveMaximum", "MaxInflight", "ProtocolVersion"} {
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Fatalf("未同时报告配置错误 %v", err)
		}
	}
	cfg := config("")
	c, err := New(cfg, WithDrainTimeout(0))
	must(t, err)
	if c.cfg.ProtocolVersion != MQTT5 || c.cfg.DrainTimeout != 0 || c.cfg.SendBurst != 30 || c.cfg.SendByteBurst != 256<<10 {
		t.Fatal("默认值错误")
	}
	cfg.Endpoints[0] = "invalid"
	if c.cfg.Endpoints[0] == "invalid" {
		t.Fatal("未复制地址")
	}
	for _, opt := range []Option{nil, WithWallClock(nil), WithDrainTimeout(-1), WithWillEvent("bad/topic", nil), WithWillEvent("test", strings.Repeat(" ", 65536))} {
		if _, err = New(config(""), opt); err == nil {
			t.Fatal("接受了无效选项")
		}
	}
	for _, cred := range []Credential{{}, DeviceSecret(strings.Repeat("~", 32)), Certificate(tls.Certificate{})} {
		if err = c.UpdateCredential(cred); err == nil {
			t.Fatal("接受了无效凭证")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err = c.WaitOnline(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err = c.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestEndpoints(t *testing.T) {
	for _, tc := range []struct {
		s  string
		ok bool
	}{
		{"tcp://127.0.0.1:1883", true},
		{"ws://[::1]/mqtt", true},
		{"ws://localhost", true},
		{"wss://example.org/mqtt", true},
		{"tls://example.org", true},
		{"tcp://example.org", false},
		{"ws://10.1.2.3", false},
		{"ws://localhost/path", false},
		{"mqtt://localhost", false},
		{"tcp://localhost/", false},
		{"tls://a:b", false},
		{"tls:///", false},
		{"tls://host:0", false},
		{"wss://host:65536", false},
		{"tls://sensitive@host", false},
		{"tls://a?b", false},
		{"tls://host#target", false},
	} {
		t.Run(tc.s, func(t *testing.T) {
			cfg := config("")
			cfg.Endpoints = []string{tc.s}
			_, err := New(cfg)
			if (err == nil) != tc.ok {
				t.Fatalf("地址校验 %v", err)
			}
			cfg.TLS = &tls.Config{InsecureSkipVerify: true}
			cfg.AllowInsecureTransport = true
			if _, err = New(cfg); err == nil {
				t.Fatal("允许跳过校验")
			}
		})
	}
	cfg := config(MQTT311)
	cfg.Endpoints = []string{"tcp://host", "ws://example.org/mqtt"}
	cfg.AllowInsecureTransport = true
	_, err := New(cfg)
	must(t, err)
	cfg.TLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{{}}}
	if _, err = New(cfg); err == nil {
		t.Fatal("接受了第二个证书来源")
	}
}

func TestCertificate(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	now := time.Date(2026, 10, 20, 0, 0, 0, 0, time.UTC)
	cn := testKey + "." + testName
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: cn}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	must(t, err)
	cred := Certificate(tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key})
	cfg := config(MQTT5)
	cfg.Credential = cred
	if _, err = New(cfg); err == nil {
		t.Fatal("允许在明文连接使用设备证书")
	}
	cfg.Endpoints = []string{"wss://mqtt.example.org"}
	cfg.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	c, err := New(cfg, WithWallClock(func() time.Time { return now }))
	must(t, err)
	info, err := c.connectConfig(nil)
	must(t, err)
	if info.TLS.ServerName != "mqtt.example.org" || len(info.TLS.Certificates) != 1 || info.Password != "" || cfg.TLS.ServerName != "" {
		t.Fatal("证书配置错误")
	}
	if _, err = cred.password(cn, now.Add(2*time.Hour), 0); !errors.Is(err, errCertificate) {
		t.Fatal(err)
	}
	if _, err = cred.password("other", now, 0); !errors.Is(err, errCertificate) {
		t.Fatal(err)
	}
}

func TestCredentialRedaction(t *testing.T) {
	cfg := config("")
	c, err := New(cfg)
	must(t, err)
	var buf bytes.Buffer
	l := slog.New(slog.NewJSONHandler(&buf, nil))
	for _, value := range []any{cfg, c, cfg.Credential} {
		l.InfoContext(t.Context(), "log", "config", value)
		_, err = fmt.Fprintf(&buf, "%v %+v %#v", value, value, value)
		must(t, err)
		b, err := json.Marshal(cfg.Credential)
		must(t, err)
		buf.Write(b)
	}
	if strings.Contains(buf.String(), cfg.Credential.secret) {
		t.Fatal("泄露密钥")
	}
}

func TestNodeDistribution(t *testing.T) {
	cfg := config(MQTT5)
	cfg.Endpoints = []string{"tls://a", "tls://b", "tls://c", "tls://d"}
	counts := make(map[string]int)
	for range 4000 {
		c, err := New(cfg)
		must(t, err)
		for i, s := range c.cfg.Endpoints {
			if s == "tls://a" {
				counts[c.cfg.Endpoints[(i+1)%4]]++
			}
		}
	}
	for _, s := range cfg.Endpoints[1:] {
		if counts[s] < 1100 || counts[s] > 1550 {
			t.Fatal(counts)
		}
	}
}
