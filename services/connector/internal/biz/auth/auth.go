// Package auth 按固定顺序执行准入、设备认证和登记。只有证明了设备身份，才检查禁用、租户状态和设备连接频率。
package auth

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/protocol/devicesign"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// Record 是一次认证使用的短生命周期副本。会话只拷贝 Device，不保存 Secret。
type Record struct {
	Device                                                 biz.Device
	Secret                                                 []byte
	Disabled, Direct, AllowSecret, AllowCertificate, Debug bool
	PasswordTTL                                            time.Duration
}

// String 屏蔽直接格式化认证上下文时的密钥。
func (Record) String() string { return "[REDACTED]" }

// GoString 同时屏蔽 %#v。
func (Record) GoString() string { return "[REDACTED]" }

// Read 描述本次回源的新鲜度下限和凭据要求。
type Read struct {
	After                  time.Time
	WithoutSecret, Recheck bool
}

// Source 先确认产品存在，再读取与产品、租户匹配的认证上下文。
type Source interface {
	Cached(k biz.Key, read Read) bool
	Resolve(ctx context.Context, k biz.Key, read Read) (Record, biz.Result)
	Allowed(ctx context.Context, d biz.Device, name string, publish bool) bool
}

// Admission 区分认证前的 IP、回源名额和成功认证后的设备、租户频率。
type Admission interface {
	Preflight(ctx context.Context, k biz.Key, remote string) biz.Result
	Failure(k biz.Key, remote string)
	Resolve(ctx context.Context, productKey string) bool
	Device(ctx context.Context, d biz.Device) biz.Result
}

// Tenants 只在完整同步后允许已启用的租户连接。
type Tenants interface {
	Check(ctx context.Context, id uuid.UUID) biz.Result
}

// Certificates 对经 TLS 核对的链检查绑定及吊销状态。
type Certificates interface {
	Verify(ctx context.Context, c biz.Certificate) biz.Result
}

// Registry 提供登录前的代标记快照和纠偏时的条件写。
type Registry interface {
	Generation(k biz.Key) biz.Generation
	LowerWatermark(ctx context.Context, d biz.Device, rejected int64) (bool, error)
}

// Pending 维护待定会话索引、上线速率与登记。每次重新回源后先更新索引，才进行任何状态检查。
type Pending interface {
	Update(s biz.Session) bool
	Reserve(ctx context.Context, d biz.Device) biz.Result
	Claim(ctx context.Context, g biz.Generation) (biz.Claim, error)
}

// Service 组合连接处理用的身份解析、准入与注册表端口。
type Service struct {
	// Security 只接收最终凭据校验失败的可信租户，不接收未知设备和准入拒绝。
	Security     interface{ Reject(uuid.UUID) }
	Node         string
	Wait         time.Duration
	Clock        clock.Clock
	Metrics      *telemetry.Metrics
	Log          *telemetry.Logger
	Source       Source
	Admission    Admission
	Tenants      Tenants
	Certificates Certificates
	Registry     Registry
}

type attempt struct {
	*Service
	spec              *biz.SessionSpec
	pending           Pending
	left              time.Duration
	session           biz.Session
	generation        biz.Generation
	cached            bool
	record            Record
	reserved          uuid.UUID
	rejectedDevice    uuid.UUID
	rejectedWatermark int64
}

// Authenticate 返回用于接管旧会话的登记结果。登记失败时 epoch 为 0，不能推断脚本一定没有执行。
func (s *Service) Authenticate(ctx context.Context, spec *biz.SessionSpec, p Pending,
) (biz.Session, biz.Claim, biz.Result) {
	id := &spec.Identity
	if result := s.Admission.Preflight(ctx, id.Key, spec.RemoteAddr); result != biz.Accepted {
		return biz.Session{}, biz.Claim{}, result
	}
	a := attempt{Service: s, spec: spec, pending: p, left: s.Wait, session: biz.Session{
		Node: s.Node, RemoteAddr: spec.RemoteAddr, KeepAlive: spec.KeepAlive, MQTTVersion: spec.MQTTVersion,
		Fingerprint: id.Fingerprint,
	}}
	defer func() { clear(a.record.Secret) }()
	claim, result := a.register(ctx)
	if result == biz.AuthFailed {
		s.Admission.Failure(id.Key, spec.RemoteAddr)
	}
	if claim.Status == biz.Registered {
		a.session.Epoch = claim.Epoch
	}
	return a.session, claim, result
}

func (a *attempt) register(ctx context.Context) (biz.Claim, biz.Result) {
	for i := range 3 {
		if result := a.authorize(ctx, i > 0); result != biz.Accepted {
			return biz.Claim{}, result
		}
		if a.rejectedDevice == a.session.DeviceID && a.record.Device.Revision < a.rejectedWatermark {
			// 同一设备的权威 revision 仍低于水位。CAS 失败说明又有新事件，仍需重新回源。
			lowered, err := a.Registry.LowerWatermark(ctx, a.session.Device, a.rejectedWatermark)
			if err != nil {
				a.Log.Failure(ctx, "lower_watermark", err)
				return biz.Claim{}, biz.RegistryUnavailable
			}
			if lowered {
				a.Metrics.Regressions.Inc()
			}
			a.rejectedWatermark = 0
			continue
		}
		if result := a.reserve(ctx); result != biz.Accepted {
			return biz.Claim{}, result
		}
		claim, err := a.pending.Claim(ctx, a.generation)
		if err != nil {
			a.Log.Failure(ctx, "claim", err)
			return biz.Claim{}, biz.RegistryUnavailable
		}
		switch claim.Status {
		case biz.Registered:
			return claim, biz.Accepted
		case biz.Superseded:
			return claim, biz.TakenOver
		case biz.Revoked:
			a.rejectedDevice, a.rejectedWatermark = a.session.DeviceID, claim.Watermark
		case biz.Stale:
			a.rejectedWatermark = 0
		default:
			return claim, biz.RegistryUnavailable
		}
	}
	return biz.Claim{}, biz.RegistryUnavailable
}

func (a *attempt) authorize(ctx context.Context, force bool) biz.Result {
	id := &a.spec.Identity
	a.generation = a.Registry.Generation(id.Key)
	read := Read{After: a.generation.Since, WithoutSecret: id.Fingerprint != ""}
	if force {
		read.After = a.Clock.Now()
	}
	if result := a.load(ctx, read, force); result != biz.Accepted {
		return result
	}
	if result := a.verifyProof(ctx, read); result != biz.Accepted {
		return result
	}
	if a.record.Disabled || !a.record.Direct || (!read.WithoutSecret && !a.record.AllowSecret) {
		return biz.NotAuthorized
	}
	if result := a.Tenants.Check(ctx, a.session.TenantID); result != biz.Accepted {
		return result
	}
	if w := a.spec.Will; w != nil && !a.Source.Allowed(ctx, a.session.Device, w.Topic, true) {
		return biz.NotAuthorized
	}
	return biz.Accepted
}

// verifyProof 缓存命中时密钥可能刚轮换，只有最终校验失败才计入安全窗口。
func (a *attempt) verifyProof(ctx context.Context, read Read) biz.Result {
	result := a.prove(ctx)
	if result == biz.AuthFailed && a.cached && !read.WithoutSecret {
		read.Recheck = true
		if result = a.load(ctx, read, true); result != biz.Accepted {
			return result
		}
		result = a.prove(ctx)
	}
	if result == biz.AuthFailed && a.Security != nil {
		a.Security.Reject(a.record.Device.TenantID)
	}
	return result
}

func (a *attempt) load(ctx context.Context, read Read, force bool) biz.Result {
	id := &a.spec.Identity
	a.cached = !force && a.Source.Cached(id.Key, read)
	if !a.cached {
		start := a.Clock.Now()
		wait, cancel := context.WithTimeout(ctx, a.left)
		granted := a.Admission.Resolve(wait, id.ProductKey)
		cancel()
		a.left -= a.Clock.Since(start)
		if !granted {
			return biz.Overloaded
		}
	}
	clear(a.record.Secret)
	record, result := a.Source.Resolve(ctx, id.Key, read)
	if result != biz.Accepted {
		return result
	}
	a.record = record
	a.session.Device = record.Device
	a.session.Debug = record.Debug
	a.session.ConnectTime = a.Clock.Now()
	if !a.pending.Update(a.session) {
		return biz.TakenOver
	}
	return biz.Accepted
}

func (a *attempt) prove(ctx context.Context) biz.Result {
	id := &a.spec.Identity
	if id.Fingerprint != "" {
		if !a.record.AllowCertificate {
			return biz.NotAuthorized
		}
		return a.Certificates.Verify(ctx, biz.Certificate{
			Device: a.record.Device, Fingerprint: id.Fingerprint, Chain: id.Chain,
		})
	}
	password := id.Password
	if devicesign.CheckExpiry(password.ExpireTime, a.Clock.Now(), a.record.PasswordTTL) != nil ||
		!devicesign.Verify(password, id.ClientID(), id.ClientID(), a.record.Secret) {
		return biz.AuthFailed
	}
	return biz.Accepted
}

func (a *attempt) reserve(ctx context.Context) biz.Result {
	d := a.session.Device
	if d.DeviceID == a.reserved {
		return biz.Accepted
	}
	if result := a.Admission.Device(ctx, d); result != biz.Accepted {
		return result
	}
	start := a.Clock.Now()
	wait, cancel := context.WithTimeout(ctx, a.left)
	defer cancel()
	result := a.pending.Reserve(wait, d)
	a.left -= a.Clock.Since(start)
	a.reserved = d.DeviceID
	return result
}
