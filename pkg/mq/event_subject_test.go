package mq

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseEventSubject(t *testing.T) {
	t.Parallel()
	for _, typ := range []string{
		EventTypeProp, EventTypeEvent, EventTypeStatus, EventTypeReply, EventTypeDelivery,
		EventTypeLog, EventTypeOTA, EventTypeJob, EventTypeShadow, EventTypeTopo, EventTypeLoc,
		EventTypeRaw, EventTypeCmd, EventTypeAlarm, EventTypeGeofence,
		"req.shadow", "req.config", "req.tag", "req.topo", "req.file", "req.firmware", "req.ota", "req.job", "req.cert",
	} {
		for _, p := range []int{0, 8, 1023} {
			subject := EventSubject(p, typ, tenantA, productA)
			addr, ok := ParseEventSubject(subject)
			require.True(t, ok, subject)
			require.Equal(t, EventAddress{Partition: p, Type: typ, TenantID: tenantA, ProductID: productA}, addr)
		}
	}
}

func TestInvalidEventSubject(t *testing.T) {
	t.Parallel()
	const suffix = "." + tenantHex + "." + productHex
	const prefix = "iot.evt.8.prop."
	for _, subject := range []string{
		"", "iot", "iot.evt.8", "iot.evt.8.prop", prefix + tenantHex, "iot.up.8.prop" + suffix,
		"iot.evt.-1.prop" + suffix, "iot.evt.+1.prop" + suffix, "iot.evt.00.prop" + suffix,
		"iot.evt.1024.prop" + suffix, "iot.evt.99999.prop" + suffix, "iot.evt.*.prop" + suffix,
		"iot.evt.8.unknown" + suffix, "iot.evt.8.req." + suffix, "iot.evt.8.req.*" + suffix,
		"iot.evt.8.req.tag.extra" + suffix, "iot.evt.8.prop.extra" + suffix, "iot.evt.8.req.Tag" + suffix,
		prefix + tenantA.String() + "." + productHex, prefix + tenantHex + "." + productA.String(),
		prefix + strings.ToUpper(tenantHex) + "." + productHex, prefix + tenantHex + "." + strings.ToUpper(productHex),
		prefix + strings.Repeat("0", 32) + "." + productHex, prefix + tenantHex + "." + strings.Repeat("g", 32),
		prefix + tenantHex + "." + strings.Replace(productHex, "70008", "40008", 1),
		prefix + tenantHex + "." + strings.Replace(productHex, "70008", "7000c", 1),
	} {
		addr, ok := ParseEventSubject(subject)
		require.False(t, ok, subject)
		require.Zero(t, addr, subject)
	}
}

func TestEventGapScope(t *testing.T) {
	t.Parallel()
	const prefix = "iot.evt.1.req.file." + tenantHex + "."
	for _, s := range []string{prefix + "bad", prefix, prefix + strings.ToUpper(productHex)} {
		tenant, product := EventGapScope(s)
		require.Equal(t, tenantA, tenant)
		require.Zero(t, product)
		addr, ok := ParseEventSubject(s)
		require.False(t, ok)
		require.Zero(t, addr)
	}
	for _, s := range []string{prefix + "bad.extra", "iot.evt.00.status." + tenantHex + ".bad", "iot.evt.0.unknown." + tenantHex + ".bad", "iot.evt.0.status.bad." + productHex} {
		tenant, product := EventGapScope(s)
		require.Zero(t, tenant)
		require.Zero(t, product)
	}
}

func FuzzParseEventSubject(f *testing.F) {
	for _, typ := range []string{EventTypeProp, EventTypeLog, "req.shadow", "req.firmware", "req..", "req.*"} {
		f.Add(EventSubject(0, typ, tenantA, productA))
	}
	f.Add("")
	f.Add("iot.evt.0.log.bad." + productHex)
	f.Fuzz(func(t *testing.T, subject string) {
		addr, ok := ParseEventSubject(subject)
		tenant, product := EventGapScope(subject)
		if !ok {
			require.Zero(t, addr)
			require.Zero(t, product)
			return
		}
		require.Equal(t, addr.TenantID, tenant)
		require.Equal(t, addr.ProductID, product)
		require.NoError(t, ValidateSubject(subject))
		require.True(t, ValidEventType(addr.Type))
		require.Equal(t, subject, EventSubject(addr.Partition, addr.Type, addr.TenantID, addr.ProductID))
	})
}
