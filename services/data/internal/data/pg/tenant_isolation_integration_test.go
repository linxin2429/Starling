//go:build integration

package pg_test

import (
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

const scheduleColumns = "tenant_id,id,next_attempt_at"

func TestDataTenantIsolation(t *testing.T) {
	server, err := pkgtest.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate()) })
	d := testutil.NewDB(t, server, clock.Real())

	// 和实际作业一样，巡检、重放保护和归档边界均以固定平台租户访问。
	// 归档表由迁移插入唯一行，保留它并验证 API 只能在该租户下读。
	platform := map[string]pkgtest.TenantRow{
		"data_archive_guard":    {"archive_db": "'iot_ops'"},
		"data_dlq_replay_fence": {"stream": "'UPLINK_1'", "source_partition": "1", "source_seq": "1", "target_seq": "2"},
		"data_orphan_check":     {"plan_day": "$now::date"},
	}
	business := dataTenantRows()
	tables := slices.Sorted(maps.Keys(business))
	tables = append(tables, slices.Sorted(maps.Keys(platform))...)
	t.Run("roles", func(t *testing.T) {
		checkDataTenantGrants(t, d, tables)
	})
	isolation := pkgtest.TenantIsolation{
		App:             d.App,
		Owner:           d.Migrator,
		Additional:      []*db.DB{d.Writer},
		Platform:        d.Platform,
		PlatformColumns: map[string]string{"rollup_schedule": scheduleColumns},
		Tables:          business,
	}
	pkgtest.CheckTenantIsolation(t, isolation)
	isolation.TenantID = audit.PlatformTenantID
	isolation.Tables = platform
	isolation.Existing = []string{"data_archive_guard"}
	isolation.PlatformColumns = nil
	pkgtest.CheckTenantIsolation(t, isolation)
}

// 每张表都在所有约束生效时写入有效样本，避免把违反业务约束的失败当成行策略拒绝。
func dataTenantRows() map[string]pkgtest.TenantRow {
	const (
		paths    = `'[{"path":"temperature"}]'::jsonb`
		nextHour = "$now + interval '1 hour'"
	)
	return map[string]pkgtest.TenantRow{
		"status_prefix":        {"source": "'pending'"},
		"rule_aggregate_read":  {"window_end": nextHour, "deadline": "$now + interval '2 minutes'"},
		"data_coverage":        {"source": "'raw'"},
		"coverage_gap":         {"range_end": nextHour, "cause": "'missing'", "state": "'open'"},
		"rule_aggregate_batch": {},
		"data_request": {
			"method": "'create_export'", "request_id": "gen_random_uuid()", "expires_at": nextHour,
		},
		"data_export_spec":  {},
		"rollup_schedule":   {"state": "'registering'", "minute": "5", "request_id": "gen_random_uuid()"},
		"rollup_occurrence": {"state": "'hint'", "fire_id": "$id"},
		"rollup_policy":     {"state": "'disabled'", "paths": paths},
		"rollup_window":     {"state": "'pending'", "paths": paths, "granularity": "'hour'", "target_fire_at": nextHour},
		"rollup_batch":      {"device_ids": "uuid_send($id)"},
		"rollup_roster_page": {
			"first_device_id": "$id", "last_device_id": "$id", "body_size": "16", "members": "uuid_send($id)",
		},
		"data_prefix_checkpoint": {},
		"data_model_boundary":    {"property_path": "'temperature'"},
		"data_replay_witness":    {"stream": "'UPLINK_1'", "source_partition": "1", "original_seq": "1", "target_seq": "2"},
		"data_retired_prefix":    {"kind": "'status_prefix'"},
	}
}
