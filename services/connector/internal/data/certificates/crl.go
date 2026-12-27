package certificates

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"errors"
	"fmt"
	"time"

	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/grpcx"
)

// revocations 在发布后只读。串行刷新不改写旧快照，便于在锁外复核大量会话。
type revocations struct {
	number  int64
	digest  [sha256.Size]byte
	next    time.Time
	serials map[string]struct{}
}

func (r *revocations) revoked(serial string) bool {
	_, ok := r.serials[serial]
	return ok
}

// regresses 要求吊销历史只增不减。回退后的编号即使追平，仍要收到更高编号和完整历史。
func (r *revocations) regresses(old *revocations, blocked bool) bool {
	if old == nil {
		return false
	}
	if r.number == old.number {
		return blocked || r.digest != old.digest
	}
	if r.number < old.number || len(r.serials) < len(old.serials) {
		return true
	}
	for serial := range old.serials {
		if !r.revoked(serial) {
			return true
		}
	}
	return false
}

func (c *Cache) fetchCRL(ctx context.Context, a *issuer) (*revocations, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	res, err := c.client.ResolveCertificateRevocationList(ctx, &pkiv1.ResolveCertificateRevocationListRequest{
		IssuerId: a.id,
	})
	if err != nil {
		return nil, grpcx.FromError(err)
	}
	return parseCRL(a, res, c.clock.Now())
}

func parseCRL(a *issuer, res *pkiv1.ResolveCertificateRevocationListResponse, now time.Time) (*revocations, error) {
	der := res.GetCrlDer()
	signed, err := x509.ParseRevocationList(der)
	if err != nil {
		return nil, fmt.Errorf("解析 CRL: %w", err)
	}
	if !bytes.Equal(signed.Raw, der) || res.GetIssuerId() != a.id ||
		!bytes.Equal(signed.RawIssuer, a.cert.RawSubject) || !bytes.Equal(signed.AuthorityKeyId, a.cert.SubjectKeyId) {
		return nil, errors.New("CRL 签发者不匹配或含有多余数据")
	}
	if err := signed.CheckSignatureFrom(a.cert); err != nil {
		return nil, fmt.Errorf("CRL 验签: %w", err)
	}
	if err := checkMetadata(signed, res, a.cert, now); err != nil {
		return nil, err
	}
	serials := make(map[string]struct{}, len(signed.RevokedCertificateEntries))
	for _, v := range signed.RevokedCertificateEntries {
		if v.SerialNumber.Sign() <= 0 || v.RevocationTime.IsZero() {
			return nil, errors.New("CRL 吊销条目无效")
		}
		s := v.SerialNumber.Text(16)
		if _, dup := serials[s]; dup {
			return nil, errors.New("CRL 序列号重复")
		}
		serials[s] = struct{}{}
	}
	return &revocations{
		number: res.GetNumber(), digest: sha256.Sum256(der), next: signed.NextUpdate, serials: serials,
	}, nil
}

func checkMetadata(crl *x509.RevocationList, res *pkiv1.ResolveCertificateRevocationListResponse,
	ca *x509.Certificate, now time.Time,
) error {
	if crl.Number == nil || !crl.Number.IsInt64() || crl.Number.Sign() <= 0 || crl.Number.Int64() != res.GetNumber() {
		return errors.New("CRL 编号不匹配")
	}
	start, end := crl.ThisUpdate, crl.NextUpdate
	if !res.GetThisUpdateTime().IsValid() || !res.GetNextUpdateTime().IsValid() ||
		!start.Equal(res.GetThisUpdateTime().AsTime()) || !end.Equal(res.GetNextUpdateTime().AsTime()) {
		return errors.New("CRL 时间与签名不匹配")
	}
	if start.After(now) || start.Before(ca.NotBefore) || !end.After(start) ||
		end.After(ca.NotAfter) || end.Sub(start) > time.Hour {
		return errors.New("CRL 更新时间无效")
	}
	return nil
}

type state uint8

const (
	missing state = iota
	healthy
	regressed
)

// install 在持锁期间切换可用状态和清理绑定，确保新连接不能继续使用上次的 CRL 放行。
// 对签名有效但已过期的列表，仍检查是否倒退；过期列表永远不能解除倒退状态。
func (c *Cache) install(a *issuer, next *revocations) state {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock.Now()
	a.ok = false
	if next != nil && next.regresses(a.highest, a.regressed) {
		a.regressed = true
	} else if next != nil && now.Before(next.next) {
		a.highest, a.lastGood, a.ok, a.regressed = next, now, true, false
	}
	for fp, e := range c.positive.items {
		if e.value.issuer != a {
			continue
		}
		switch {
		case !a.ok || !now.Before(e.expiry):
			c.positive.remove(fp)
		case next.revoked(e.value.serial):
			c.invalidateLocked(fp, now)
		}
	}
	if a.ok {
		return healthy
	}
	for key, e := range c.negative.items {
		if e.value == a.key {
			c.negative.remove(key)
		}
	}
	if a.regressed {
		return regressed
	}
	return missing
}
