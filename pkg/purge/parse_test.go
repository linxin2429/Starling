package purge

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseManifest(t *testing.T) {
	t.Parallel()
	const src = `service: data
tables:
  - {name: item, tenant: delete, device: delete, device_column: id}
  - {name: archive, key: [id, at], tenant: {action: expires, reason: 历史分区, retention: 24h}}
  - {name: state, tenant: custom, purge_delete: true, tenant_column: owner}
  - {name: keep, tenant: {action: retained, reason: 审计, retention: forever}}
  - {name: meta, tenant: {action: none, reason: 平台记录}}
objects:
  - {bucket: iot-exports, module: data}
valkey:
  - {pattern: "iot:dp:*", tenant: delete}
tdengine:
  - {name: event, prefix: ev_, databases: [iot_d30], tenant: delete}
`
	m, err := ParseManifest([]byte(src))
	require.NoError(t, err)
	require.Equal(t, "data", m.Service)
	require.Equal(t, ActionDelete, m.Objects[0].Tenant.Action)
	require.Equal(t, []string{"id", "tenant_id"}, m.Tables[0].ReadColumns())
	require.Empty(t, m.Tables[1].ReadColumns())
	require.Equal(t, []string{"id", "owner"}, m.Tables[2].ReadColumns())
	require.Equal(t, "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM data_purge;\n"+
		"GRANT DELETE, SELECT (id,tenant_id) ON public.item TO data_purge;\n"+
		"GRANT DELETE, SELECT (id,owner) ON public.state TO data_purge;\n", grantsSQL("data_purge", m.Tables))
	for _, c := range []struct{ old, new string }{
		{"item", "bad-name"},
		{"item", "state"},
		{"service: data", "service: -"},
		{"tenant: delete", "tenant: destroyed"},
		{"device_column: id", "device_column: invalid,id"},
		{"device_column: id", "device_column: ''"},
		{"tenant: delete", "tenant: []"},
		{"tenant: delete", "tenant: {action: delete, unknown: true}"},
		{"tenant: delete", "tenant: {action: none}"},
		{"tenant: delete", "tenant: {action: none, reason: 无}"},
		{"tenant: custom", "tenant: anonymize"},
		{"tenant: custom", "tenant: ''"},
		{"name: meta", "name: meta, wrong: true"},
		{"retention: 24h", "retention: -1s"},
		{"retention: 24h", "retention: ''"},
		{"[id, at]", "[id,id]"},
		{"module: data", "module: device"},
		{"iot:dp:*", "*"},
		{"iot_d30", "bad-name"},
		{"ev_", "''"},
	} {
		bad := strings.Replace(src, c.old, c.new, 1)
		_, err = ParseManifest([]byte(bad))
		require.Error(t, err, "%s → %s", c.old, c.new)
	}
	for _, bad := range []string{"service: data", src + "---\nservice: data\n", "service: bad-name\n", "service: data\ntables: [{name: foo}]"} {
		_, err = ParseManifest([]byte(bad))
		require.Error(t, err)
	}
	role, err := Role("data_app")
	require.NoError(t, err)
	require.Equal(t, "data_purge", role)
	for _, bad := range []string{"foo", "_app", "foo;_app"} {
		_, err = Role(bad)
		require.Error(t, err)
	}
}

func FuzzParseManifest(f *testing.F) {
	f.Add([]byte("service: device\ntables: [{name: device, tenant: delete}]"))
	f.Add([]byte("service: device\ntables: [{name: faulty, tenant: {action: none}}]"))
	f.Fuzz(func(t *testing.T, data []byte) {
		m, err := ParseManifest(data)
		if err != nil {
			return
		}
		require.NotEmpty(t, m.Tables)
		for i := range m.Tables {
			require.NotEmpty(t, m.Tables[i].Key)
			require.NotEmpty(t, m.Tables[i].Tenant.Action)
		}
	})
}
