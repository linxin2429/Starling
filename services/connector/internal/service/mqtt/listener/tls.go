package listener

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/services/connector/conf"
)

const reloadInterval = 30 * time.Second

// certificates 只有启动流程和接替它的轮询协程写入，新连接各自持有一份不可变配置。
type certificates struct {
	current atomic.Pointer[tls.Config]
	digest  [3][sha256.Size]byte
	policy  *pkgconf.SecretPolicy
}

func (s *Server) watchTLS(ctx context.Context) {
	ticker := s.clk.NewTicker(reloadInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C():
			updated, err := s.tls.reload(s.cfg.TLS, s.clk)
			switch {
			case err != nil:
				s.metrics.Reloads.WithLabelValues("tls", "failed").Inc()
				s.log.Failure(ctx, "tls_reload", err)
			case updated:
				s.metrics.Reloads.WithLabelValues("tls", "ok").Inc()
			}
		}
	}
}

// 同一卷内允许 Kubernetes 的 ..data 符号链接，禁止凭据文件链接到卷外。
func readFile(path string) ([]byte, error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, fmt.Errorf("打开凭据目录: %w", err)
	}
	defer root.Close()
	return root.ReadFile(filepath.Base(path))
}

func (c *certificates) reload(paths conf.TLS, clk clock.Clock) (bool, error) {
	cert, err := readFile(paths.CertPath)
	if err != nil {
		return false, fmt.Errorf("读取服务端证书: %w", err)
	}
	key, err := readFile(paths.KeyPath)
	if err != nil {
		return false, fmt.Errorf("读取服务端密钥: %w", err)
	}
	defer clear(key)
	trust, err := readFile(paths.ClientCAPath)
	if err != nil {
		return false, fmt.Errorf("读取设备 CA: %w", err)
	}
	digest := [3][sha256.Size]byte{sha256.Sum256(cert), sha256.Sum256(key), sha256.Sum256(trust)}
	if c.digest == digest {
		return false, nil
	}

	// 校验本次读出的原文，避免轮换期间检查的文件和最终生效的文件来自不同版本。
	if c.policy != nil {
		value := struct {
			Key string `secret:"required"`
		}{Key: strings.TrimSpace(string(key))}
		if err := pkgconf.CheckSecrets(value, *c.policy); err != nil {
			return false, fmt.Errorf("服务端密钥: %w", err)
		}
	}
	pair, err := serverPair(cert, key, clk.Now())
	if err != nil {
		return false, err
	}
	pool, err := deviceCAs(trust, c.policy)
	if err != nil {
		return false, err
	}
	c.current.Store(&tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{pair},
		ClientAuth:   tls.VerifyClientCertIfGiven,
		ClientCAs:    pool,
		Time:         clk.Now,
	})
	c.digest = digest
	return true, nil
}

func serverPair(cert, key []byte, now time.Time) (tls.Certificate, error) {
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("加载服务端证书和密钥: %w", err)
	}
	// X509KeyPair 只验证首张证书与私钥是否配对。附带的中间证书也必须可用，
	// 否则会替换仍有效的配置，导致依赖这条链的设备在下次握手时失败。
	chain, err := parseCertificates(cert)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("解析服务端证书: %w", err)
	}
	public := chain[0]
	if k, ok := public.PublicKey.(*ecdsa.PublicKey); !ok || k.Curve != elliptic.P256() {
		return tls.Certificate{}, errors.New("服务端证书必须使用 ECDSA P-256")
	}
	if now.Before(public.NotBefore) || now.After(public.NotAfter) {
		return tls.Certificate{}, errors.New("服务端证书未生效或已过期")
	}
	if public.IsCA || public.KeyUsage != 0 && public.KeyUsage&x509.KeyUsageDigitalSignature == 0 ||
		len(public.ExtKeyUsage) > 0 && !slices.Contains(public.ExtKeyUsage, x509.ExtKeyUsageServerAuth) &&
			!slices.Contains(public.ExtKeyUsage, x509.ExtKeyUsageAny) {
		return tls.Certificate{}, errors.New("证书用途不允许服务端认证")
	}
	if err := validateIssuers(chain, now); err != nil {
		return tls.Certificate{}, err
	}
	pair.Leaf = public
	return pair, nil
}

func validateIssuers(chain []*x509.Certificate, now time.Time) error {
	for i, parent := range chain[1:] {
		child := chain[i]
		if !bytes.Equal(child.RawIssuer, parent.RawSubject) ||
			now.Before(parent.NotBefore) || now.After(parent.NotAfter) {
			return errors.New("服务端中间证书签发者或有效期不匹配")
		}
		if err := child.CheckSignatureFrom(parent); err != nil {
			return fmt.Errorf("校验服务端中间证书: %w", err)
		}
	}
	return nil
}

func parseCertificates(bundle []byte) ([]*x509.Certificate, error) {
	var parsed []*x509.Certificate
	bundle = bytes.TrimSpace(bundle)
	if len(bundle) == 0 {
		return nil, errors.New("证书链为空")
	}
	for len(bundle) > 0 {
		block, rest := pem.Decode(bundle)
		if !bytes.HasPrefix(bundle, []byte("-----BEGIN CERTIFICATE-----")) ||
			block == nil || block.Type != "CERTIFICATE" ||
			bytes.Count(bundle[:len(bundle)-len(rest)], []byte("-----BEGIN ")) != 1 {
			return nil, errors.New("证书链包含不完整的 PEM 证书或多余内容")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("解析证书: %w", err)
		}
		parsed = append(parsed, cert)
		bundle = bytes.TrimSpace(rest)
	}
	return parsed, nil
}

func deviceCAs(bundle []byte, policy *pkgconf.SecretPolicy) (*x509.CertPool, error) {
	chain, err := parseCertificates(bundle)
	if err != nil {
		return nil, fmt.Errorf("设备 CA: %w", err)
	}
	pool := x509.NewCertPool()
	for _, cert := range chain {
		if !cert.IsCA || !cert.BasicConstraintsValid || cert.KeyUsage != 0 && cert.KeyUsage&x509.KeyUsageCertSign == 0 {
			return nil, errors.New("设备 CA 证书无效")
		}
		if policy != nil {
			if err := policy.CheckCA(cert); err != nil {
				return nil, fmt.Errorf("设备 CA: %w", err)
			}
		}
		pool.AddCert(cert)
	}
	return pool, nil
}
