package certificates

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/google/uuid"

	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// 查询前后检查同一签发者及其吊销状态。墓碑采用递增序号，同一时钟刻度内的吊销也不会遗漏。
type read struct {
	identity
	key        issuerKey
	serial     string
	device     uuid.UUID
	generation uint64
	recheck    bool
}

func (c *Cache) lookup(ctx context.Context, cert biz.Certificate, recheck bool) biz.Result {
	r := read{
		identity: identity{tenant: cert.Device.TenantID, fingerprint: cert.Fingerprint},
		key:      sha256.Sum256(cert.Chain[1].Raw), serial: cert.Chain[0].SerialNumber.Text(16),
		device: cert.Device.DeviceID, recheck: recheck,
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	for ctx.Err() == nil {
		if result := c.prepare(&r); result != "" {
			return result
		}
		b, result := c.fetch(ctx, r.identity)
		if ctx.Err() != nil {
			return biz.DependencyUnavailable
		}
		if out := c.commit(cert, r, b, result); out != "" {
			return out
		}
		if recheck && !c.take(ctx) {
			return biz.DependencyUnavailable
		}
	}
	return biz.DependencyUnavailable
}

func (c *Cache) prepare(r *read) biz.Result {
	c.mu.Lock()
	defer c.mu.Unlock()
	a := c.byCert[r.key]
	if denied := a.deny(*r); denied != "" {
		return denied
	}
	r.generation = c.generation
	now := c.clock.Now()
	if r.recheck || (a != nil && !a.current(now)) {
		return ""
	}
	if key, hit := c.negative.get(r.identity, now); hit && key == r.key {
		return biz.AuthFailed
	}
	b, hit := c.positive.get(r.fingerprint, now)
	if !hit || b.tenant != r.tenant || b.issuer != a || b.serial != r.serial {
		return ""
	}
	return match(r.device, b.device)
}

type resolved struct {
	device uuid.UUID
	issuer string
	expiry time.Time
}

func (c *Cache) fetch(ctx context.Context, id identity) (resolved, biz.Result) {
	b, err := c.client.ResolveCertificateBinding(ctx, &pkiv1.ResolveCertificateBindingRequest{
		TenantId: id.tenant.String(), FingerprintSha256: id.fingerprint,
	})
	if err != nil {
		e := grpcx.FromError(err)
		if errorx.IsReasonOf(e, pkiv1.PkiErrorReason_PKI_ERROR_REASON_PKI_CERTIFICATE_NOT_FOUND) {
			return resolved{}, biz.AuthFailed
		}
		c.log.Failure(ctx, "pki_binding", e)
		return resolved{}, biz.DependencyUnavailable
	}
	device, err := idgen.Parse(b.GetDeviceId())
	if err != nil || device == uuid.Nil || device.String() != b.GetDeviceId() ||
		!validID(b.GetIssuerId()) || !validID(b.GetCertificateId()) ||
		!b.GetExpireTime().IsValid() || !c.clock.Now().Before(b.GetExpireTime().AsTime()) {
		c.log.Failure(ctx, "pki_binding", errors.New("PKI 返回的绑定无效"))
		return resolved{}, biz.DependencyUnavailable
	}
	return resolved{device: device, issuer: b.GetIssuerId(), expiry: b.GetExpireTime().AsTime()}, biz.Accepted
}

func validID(s string) bool {
	id, err := idgen.Parse(s)
	return err == nil && id != uuid.Nil && s == id.String()
}

// commit 的空结果要求重新回源。网络请求始终在锁外完成。
func (c *Cache) commit(cert biz.Certificate, r read, b resolved, result biz.Result) biz.Result {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock.Now()
	tombstone, _ := c.tombstones.get(r.fingerprint, now)
	if r.generation < max(tombstone, c.dropped) {
		return ""
	}
	if denied := c.byCert[r.key].deny(r); denied != "" {
		return denied
	}
	if result == biz.AuthFailed && !r.recheck {
		if old, ok := c.positive.get(r.fingerprint, now); ok && old.tenant == r.tenant {
			c.positive.remove(r.fingerprint)
		}
		c.negative.put(r.identity, r.key, now.Add(negativeTTL))
	}
	if result != biz.Accepted {
		return result
	}
	a := c.issuerLocked(b.issuer, r.key, cert, now)
	if a == nil {
		return biz.DependencyUnavailable
	}
	if !now.Before(b.expiry) {
		return biz.DependencyUnavailable
	}
	if !now.Before(cert.Chain[0].NotAfter) {
		return biz.AuthFailed
	}
	if !r.recheck {
		c.negative.remove(r.identity)
		expiry := now.Add(jitter(c.cfg.BindingTTL))
		if b.expiry.Before(expiry) {
			expiry = b.expiry
		}
		if cert.Chain[0].NotAfter.Before(expiry) {
			expiry = cert.Chain[0].NotAfter
		}
		v := binding{tenant: r.tenant, device: b.device, issuer: a, serial: r.serial}
		c.positive.put(r.fingerprint, v, expiry)
	}
	return match(r.device, b.device)
}

func match(want, got uuid.UUID) biz.Result {
	if want != got {
		return biz.AuthFailed
	}
	return biz.Accepted
}

// issuerLocked 仅在首次绑定成功时登记签发证书，随后禁止签发者 ID 与证书的关系发生变化。
func (c *Cache) issuerLocked(id string, key issuerKey, cert biz.Certificate, now time.Time) *issuer {
	a := c.byCert[key]
	if a != nil {
		if a.id != id {
			return nil
		}
		if a.idle {
			a.idle = false
			signal(a.refresh)
		}
		return a
	}
	if c.byID[id] != nil {
		return nil
	}
	a = &issuer{id: id, key: key, cert: cert.Chain[1], refresh: make(chan struct{}, 1), firstSeen: now}
	c.byID[id] = a
	c.byCert[key] = a
	signal(c.discovered)
	return a
}

func (a *issuer) current(now time.Time) bool {
	return a.ok && !a.regressed && now.Before(a.highest.next)
}

func (a *issuer) deny(r read) biz.Result {
	if a == nil {
		return ""
	}
	if a.regressed {
		return biz.DependencyUnavailable
	}
	if !r.recheck && a.highest != nil && a.highest.revoked(r.serial) {
		return biz.NotAuthorized
	}
	return ""
}
