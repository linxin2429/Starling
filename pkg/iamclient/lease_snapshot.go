package iamclient

import (
	"crypto/sha256"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
)

// 每项按主体、用途、密钥、应用修订和权限集合区分，批次内的编号不影响授权。
// IAM 拒绝时不返回主体详情。零代次只用于标记首次请求的拒绝，不作为获准凭据。
type grantClaim struct {
	subject grantIdentity
	terms   [sha256.Size]byte
	epoch   int64
}

type grantSnapshot struct {
	tenantEpoch, grantEpoch int64
	claims                  []grantClaim
}

type observedPrincipal struct {
	epoch int64
	until time.Time
}

type observedCheck struct {
	allowed, denied uint64
	until           time.Time
}

func snapshotOf(req *iamv1.BatchCheckGrantsRequest, r *iamv1.BatchCheckGrantsResponse) *grantSnapshot {
	s := &grantSnapshot{
		tenantEpoch: r.GetTenantEpoch(), grantEpoch: r.GetGrantEpoch(),
		claims: make([]grantClaim, len(req.GetChecks())),
	}
	for i, check := range req.GetChecks() {
		// 权限码不含空字符，排序后取摘要，不留存权限清单或密钥引用。
		parts := make([]string, 3+len(check.GetRequiredPermissions()))
		parts[0] = check.GetPurpose().String()
		parts[1] = strings.ToLower(check.GetAccessKeyRef())
		parts[2] = strconv.FormatInt(check.GetAppRevision(), 10)
		copy(parts[3:], check.GetRequiredPermissions())
		slices.Sort(parts[3:])
		s.claims[i] = grantClaim{
			subject: identityOf(check), epoch: r.GetResults()[i].GetPrincipalEpoch(),
			terms: sha256.Sum256([]byte(strings.Join(parts, "\x00"))),
		}
	}
	return s
}

// 同一临界区接纳权威代次和签发租约。即便整批被拒，已观察到的新代次也必须立即淘汰旧许可。
func (g *GrantLeases) observe(l GrantLease, req *iamv1.BatchCheckGrantsRequest,
	r *iamv1.BatchCheckGrantsResponse,
) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	gen := l.gen
	if !l.current(GrantTimeout) || gen.tenantEpoch > l.snapshot.tenantEpoch || gen.grantEpoch > l.snapshot.grantEpoch {
		return false
	}
	gen.tenantEpoch, gen.grantEpoch = l.snapshot.tenantEpoch, l.snapshot.grantEpoch
	current := true
	for i, c := range l.snapshot.claims {
		if !gen.observeClaim(l, c, req.GetChecks()[i].GetExpectedEpochs(), r.GetResults()[i].GetAllowed()) {
			current = false
		}
	}
	return current
}

func (gen *generation) observeClaim(l GrantLease, c grantClaim, expected *iamv1.GrantEpochs, allowed bool) bool {
	seen := gen.subjects[c.subject]
	if c.epoch > 0 {
		if c.epoch < seen.epoch {
			return false
		}
		seen.epoch = c.epoch
		seen.until = later(seen.until, l.start.Add(GrantLifetime))
		gen.subjects[c.subject] = seen
	}
	if !allowed {
		if expected != nil && (expected.GetTenantEpoch() != gen.tenantEpoch ||
			expected.GetGrantEpoch() != gen.grantEpoch || expected.GetPrincipalEpoch() < seen.epoch) {
			// 旧授权的拒绝不撤销其他代次的许可。
			return true
		}
		c.epoch = expected.GetPrincipalEpoch()
		return gen.observeCheck(l, c, false)
	}
	// 同一次获准同时覆盖首次申请和使用相同三代次的续租。
	if !gen.observeCheck(l, c, true) {
		return false
	}
	c.epoch = 0
	return gen.observeCheck(l, c, true)
}

// 以发起顺序区分同一授权的交叉响应。先发的拒绝不能撤销后来获准的许可，反过来也一样。
func (gen *generation) observeCheck(l GrantLease, c grantClaim, allowed bool) bool {
	seen := gen.checks[c]
	if allowed {
		if seen.denied > l.sequence {
			return false
		}
		seen.allowed = max(seen.allowed, l.sequence)
	} else {
		if seen.allowed > l.sequence {
			return false
		}
		seen.denied = max(seen.denied, l.sequence)
	}
	seen.until = later(seen.until, l.start.Add(GrantLifetime))
	gen.checks[c] = seen
	return true
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func (gen *generation) matches(l GrantLease) bool {
	if gen.tenantEpoch != l.snapshot.tenantEpoch || gen.grantEpoch != l.snapshot.grantEpoch {
		return false
	}
	for _, c := range l.snapshot.claims {
		if gen.subjects[c.subject].epoch != c.epoch || gen.checks[c].denied > l.sequence {
			return false
		}
		c.epoch = 0
		if gen.checks[c].denied > l.sequence {
			return false
		}
	}
	return true
}

func (gen *generation) sweep(now time.Time) {
	maps.DeleteFunc(gen.subjects, func(_ grantIdentity, v observedPrincipal) bool { return !now.Before(v.until) })
	maps.DeleteFunc(gen.checks, func(_ grantClaim, v observedCheck) bool { return !now.Before(v.until) })
}
