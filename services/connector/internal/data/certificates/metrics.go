package certificates

import (
	"crypto/sha256"
	"time"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// report 只统计仍在使用的签发者。尚未拉取成功时从第一次绑定开始计时，避免长期故障无告警。
func (c *Cache) report(sessions []biz.Certificate) {
	active := make(map[issuerKey]bool)
	for i := range sessions {
		cert := &sessions[i]
		if len(cert.Chain) >= 2 && cert.Chain[1] != nil {
			active[sha256.Sum256(cert.Chain[1].Raw)] = true
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock.Now()
	for fp, entry := range c.positive.items {
		if !now.Before(entry.expiry) {
			c.positive.remove(fp)
			continue
		}
		active[entry.value.issuer.key] = true
	}
	var oldest time.Time
	regressions := 0
	for key, a := range c.byCert {
		if a.regressed {
			regressions++
		}
		if !active[key] {
			continue
		}
		since := a.lastGood
		if since.IsZero() {
			since = a.firstSeen
		}
		if oldest.IsZero() || since.Before(oldest) {
			oldest = since
		}
	}
	c.metrics.RegressedIssuers.Set(float64(regressions))
	if oldest.IsZero() {
		c.metrics.CRLAge.Reset()
	} else {
		c.metrics.CRLAge.WithLabelValues().Set(max(0, now.Sub(oldest).Seconds()))
	}
}
