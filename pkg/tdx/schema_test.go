package tdx

import (
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var describeCols = []string{"field", "type", "length", "note", "encode", "compress", "level"}

func describeRow(field, typ string, length int, note string) []driver.Value {
	return []driver.Value{field, typ, int64(length), note, "lz4", "lz4", "medium"}
}

func eventDescribe() fakeResult {
	return fakeResult{cols: describeCols, rows: [][]driver.Value{
		describeRow("ts", "TIMESTAMP", 8, ""),
		describeRow("mid", "VARCHAR", 32, "COMPOSITE KEY"),
		describeRow("event_id", "VARCHAR", 64, ""),
		describeRow("params", "VARCHAR", 256, ""),
		describeRow("tenant_id", "VARCHAR", 32, "TAG"),
		describeRow("device_id", "VARCHAR", 32, "TAG"),
	}}
}

func eventStable() SuperTable {
	return SuperTable{
		DB: "iot_d90", Name: "event",
		Columns: []Column{
			{Name: "ts", Type: TypeTimestamp},
			{Name: "mid", Type: Varchar(32), PrimaryKey: true},
			{Name: "event_id", Type: Varchar(64)},
			{Name: "params", Type: Varchar(256)},
		},
		Tags: []Column{{Name: "tenant_id", Type: Varchar(32)}, {Name: "device_id", Type: Varchar(32)}},
	}
}

func TestDatabaseOptions(t *testing.T) {
	t.Parallel()
	o := DatabaseOptions{
		Name: "iot_d90", KeepDays: 90, DurationDays: 10, Replica: 3, CacheModel: CacheModelBoth,
		VGroups: 48, CacheSizeMB: 64, WALLevel: 1,
	}
	require.NoError(t, o.validate())
	assert.Equal(t, "CREATE DATABASE IF NOT EXISTS `iot_d90` KEEP 90d DURATION 10d REPLICA 3 PRECISION 'ms'"+
		" CACHEMODEL 'both' VGROUPS 48 CACHESIZE 64 WAL_LEVEL 1", o.createDatabaseSQL())

	bad := []DatabaseOptions{
		{Name: "D"},
		{Name: "d", Precision: "s"},
		{Name: "d", CacheModel: "all"},
		{Name: "d", KeepDays: -1},
		{Name: "d", KeepDays: 2, DurationDays: 1},
		{Name: "d", Replica: 2},
		{Name: "d", WALLevel: 3},
	}
	for _, b := range bad {
		assert.Error(t, b.validate(), "%+v", b)
	}
}

func TestEnsureDatabase(t *testing.T) {
	t.Parallel()
	db := newFakeDB()
	db.results["ins_databases"] = fakeResult{
		cols: []string{"name", "keep", "duration", "cachemodel", "replica", "precision", "vgroups", "wal_level", "cachesize"},
		rows: [][]driver.Value{{"iot_d90", "90d,90d,90d", "10d", "both", int64(1), "ms", int64(2), int64(1), int64(1)}},
	}
	reg := prometheus.NewRegistry()
	c := newTestClient(t, Deps{Registerer: reg}, db, &fakeWriter{})
	info, err := c.EnsureDatabase(t.Context(), DatabaseOptions{Name: "iot_d90", KeepDays: 90, DurationDays: 10})
	require.NoError(t, err)
	assert.Equal(t, "both", info.CacheModel)
	assert.Equal(t, 2, info.VGroups)
	assert.Contains(t, db.execLog()[0], "CREATE DATABASE IF NOT EXISTS `iot_d90`")

	_, err = c.EnsureDatabase(t.Context(), DatabaseOptions{Name: "iot_d90", Precision: "us"})
	assert.ErrorIs(t, err, ErrDatabaseMismatch)
	_, err = c.EnsureDatabase(t.Context(), DatabaseOptions{Name: "Bad"})
	assert.ErrorIs(t, err, ErrInvalidIdentifier)

	_, err = c.DescribeDatabase(t.Context(), "iot_none")
	require.NoError(t, err, "fake 对任意库返回同一行")
	db.results["ins_databases"] = fakeResult{cols: []string{"name"}}
	_, err = c.DescribeDatabase(t.Context(), "iot_none")
	assert.ErrorIs(t, err, ErrSchemaMismatch)

	db.execErr["CREATE DATABASE"] = taosErr(0x2619, "Invalid duration value")
	_, err = c.EnsureDatabase(t.Context(), DatabaseOptions{Name: "iot_d30"})
	assert.Error(t, err)
	assert.InDelta(t, 1, testutil.ToFloat64(c.metrics.schemaDDL.WithLabelValues("create", "error")), 0)
}

func TestSuperTableValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(*SuperTable)
		want   error
	}{
		{"bad_db", func(s *SuperTable) { s.DB = "D" }, ErrInvalidIdentifier},
		{"bad_name", func(s *SuperTable) { s.Name = "E" }, ErrInvalidIdentifier},
		{"few_columns", func(s *SuperTable) { s.Columns = s.Columns[:1] }, ErrInvalidSchema},
		{"no_tags", func(s *SuperTable) { s.Tags = nil }, ErrInvalidSchema},
		{"first_not_ts", func(s *SuperTable) { s.Columns[0].Name = "time" }, ErrInvalidSchema},
		{"pk_third", func(s *SuperTable) { s.Columns[1].PrimaryKey, s.Columns[2].PrimaryKey = false, true }, ErrInvalidSchema},
		{"pk_double", func(s *SuperTable) { s.Columns[1].Type = TypeDouble }, ErrInvalidSchema},
		{"dup", func(s *SuperTable) { s.Columns[3].Name = "event_id" }, ErrInvalidSchema},
		{"tag_pk", func(s *SuperTable) { s.Tags[0].PrimaryKey = true }, ErrInvalidSchema},
		{"tag_clash", func(s *SuperTable) { s.Tags[0].Name = "mid" }, ErrInvalidSchema},
		{"bad_type", func(s *SuperTable) { s.Columns[2].Type = Varchar(0) }, ErrInvalidSchema},
		{"budget", func(s *SuperTable) { s.Columns[3].Type = Varchar(MaxVarcharLen) }, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			st := eventStable()
			st.Columns = append([]Column(nil), st.Columns...)
			st.Tags = append([]Column(nil), st.Tags...)
			tt.mutate(&st)
			err := st.validate()
			if tt.want == nil {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, tt.want)
			}
		})
	}
	st := eventStable()
	assert.Equal(t, "CREATE STABLE IF NOT EXISTS `iot_d90`.`event` (`ts` TIMESTAMP, `mid` VARCHAR(32) PRIMARY KEY,"+
		" `event_id` VARCHAR(64), `params` VARCHAR(256)) TAGS (`tenant_id` VARCHAR(32), `device_id` VARCHAR(32))",
		st.createSQL())
}

func TestEnsureSuperTable(t *testing.T) {
	t.Parallel()
	db := newFakeDB()
	db.results["DESCRIBE `iot_d90`.`event`"] = fakeResult{err: taosErr(0x2603, "Table does not exist")}
	c := newTestClient(t, Deps{}, db, &fakeWriter{})
	added, err := c.EnsureSuperTable(t.Context(), eventStable())
	require.NoError(t, err)
	assert.Empty(t, added)
	assert.Contains(t, db.execLog()[0], "CREATE STABLE IF NOT EXISTS `iot_d90`.`event`")

	db.results["DESCRIBE `iot_d90`.`event`"] = eventDescribe()
	st := eventStable()
	st.Columns = append(st.Columns, Column{Name: "event_type", Type: Varchar(8)})
	added, err = c.EnsureSuperTable(t.Context(), st)
	require.NoError(t, err)
	assert.Equal(t, []string{"event_type"}, added)
	assert.Equal(t, "ALTER STABLE `iot_d90`.`event` ADD COLUMN `event_type` VARCHAR(8)", db.execLog()[1])

	conflicts := []func(*SuperTable){
		func(s *SuperTable) { s.Tags = s.Tags[:1] },
		func(s *SuperTable) { s.Tags[1].Name = "product_id" },
		func(s *SuperTable) { s.Columns[1].PrimaryKey = false },
	}
	for i, mutate := range conflicts {
		st := eventStable()
		st.Tags = append([]Column(nil), st.Tags...)
		st.Columns = append([]Column(nil), st.Columns...)
		mutate(&st)
		_, err := c.EnsureSuperTable(t.Context(), st)
		assert.ErrorIs(t, err, ErrSchemaConflict, "case %d", i)
	}

	db.results["DESCRIBE `iot_d90`.`event`"] = fakeResult{err: taosErr(0x0019, "timeout")}
	_, err = c.EnsureSuperTable(t.Context(), eventStable())
	assert.ErrorIs(t, err, ErrUnavailable)
}

func TestAddColumns(t *testing.T) {
	t.Parallel()
	db := newFakeDB()
	db.results["DESCRIBE `iot_d90`.`event`"] = eventDescribe()
	reg := prometheus.NewRegistry()
	c := newTestClient(t, Deps{Registerer: reg}, db, &fakeWriter{})

	added, err := c.AddColumns(t.Context(), "iot_d90", "event", []Column{
		{Name: "event_id", Type: Varchar(64)},  // 已存在
		{Name: "params", Type: Varchar(1024)},  // 加宽
		{Name: "event_type", Type: Varchar(8)}, // 新增
		{Name: "event_id", Type: Varchar(16)},  // 现有更宽，不变
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"params", "event_type"}, added)
	assert.Equal(t, []string{
		"ALTER STABLE `iot_d90`.`event` MODIFY COLUMN `params` VARCHAR(1024)",
		"ALTER STABLE `iot_d90`.`event` ADD COLUMN `event_type` VARCHAR(8)",
	}, db.execLog())
	assert.InDelta(t, 1, testutil.ToFloat64(c.metrics.schemaDDL.WithLabelValues("modify_column", "ok")), 0)

	tests := []struct {
		name string
		db   string
		st   string
		cols []Column
		want error
	}{
		{"bad_db", "D", "event", nil, ErrInvalidIdentifier},
		{"bad_stable", "iot_d90", "E", nil, ErrInvalidIdentifier},
		{"pk", "iot_d90", "event", []Column{{Name: "x", Type: TypeInt, PrimaryKey: true}}, ErrInvalidSchema},
		{"bad_col", "iot_d90", "event", []Column{{Name: "X", Type: TypeInt}}, ErrInvalidIdentifier},
		{"type_change", "iot_d90", "event", []Column{{Name: "params", Type: TypeInt}}, ErrSchemaConflict},
		{"tag_clash", "iot_d90", "event", []Column{{Name: "tenant_id", Type: Varchar(32)}}, ErrSchemaConflict},
		{"budget", "iot_d90", "event", []Column{
			{Name: "a1", Type: Varchar(MaxVarcharLen)},
			{Name: "a2", Type: Varchar(MaxVarcharLen)},
			{Name: "a3", Type: Varchar(MaxVarcharLen)},
		}, ErrRowBudgetExceeded},
	}
	for _, tt := range tests {
		_, err := c.AddColumns(t.Context(), tt.db, tt.st, tt.cols)
		assert.ErrorIs(t, err, tt.want, tt.name)
	}

	// 并发加列：列已存在（0x036B）视为成功
	db.execErr["`c_race`"] = taosErr(0x036B, "Column already exists")
	added, err = c.AddColumns(t.Context(), "iot_d90", "event", []Column{{Name: "c_race", Type: TypeInt}})
	require.NoError(t, err)
	assert.Empty(t, added)

	db.execErr["`c_fail`"] = taosErr(0x0019, "timeout")
	_, err = c.AddColumns(t.Context(), "iot_d90", "event", []Column{{Name: "c_fail", Type: TypeInt}})
	assert.ErrorIs(t, err, ErrUnavailable)

	db.results["DESCRIBE `iot_d90`.`weird`"] = fakeResult{cols: describeCols, rows: [][]driver.Value{
		describeRow("ts", "TIMESTAMP", 8, ""), describeRow("j", "JSON", 4096, "TAG"),
	}}
	_, _, err = c.DescribeSuperTable(t.Context(), "iot_d90", "weird")
	assert.ErrorIs(t, err, ErrInvalidSchema)
}

func TestDropTables(t *testing.T) {
	t.Parallel()
	db := newFakeDB()
	c := newTestClient(t, Deps{}, db, &fakeWriter{})
	tables := make([]string, 0, 150)
	for i := range 150 {
		tables = append(tables, fmt.Sprintf("p_%d", i))
	}
	require.NoError(t, c.DropTables(t.Context(), "iot_d90", tables))
	log := db.execLog()
	require.Len(t, log, 2, "每条语句最多 100 张表")
	assert.True(t, strings.HasPrefix(log[0], "DROP TABLE IF EXISTS `iot_d90`.`p_0`, IF EXISTS `iot_d90`.`p_1`"))
	assert.Equal(t, 50, strings.Count(log[1], "IF EXISTS"))

	assert.ErrorIs(t, c.DropTables(t.Context(), "D", nil), ErrInvalidIdentifier)
	assert.ErrorIs(t, c.DropTables(t.Context(), "iot_d90", []string{"x;y"}), ErrInvalidIdentifier)
	db.execErr["DROP TABLE"] = taosErr(0x0019, "timeout")
	assert.ErrorIs(t, c.DropTables(t.Context(), "iot_d90", []string{"p_1"}), ErrUnavailable)
}
