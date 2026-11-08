//go:build spike

package tdengine

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	osexec "os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonstmt "github.com/taosdata/driver-go/v3/common/stmt"
	"github.com/taosdata/driver-go/v3/ws/unified"
	"github.com/testcontainers/testcontainers-go/network"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/tdx"
	"github.com/dengxinlin/iot-platform/pkg/testutil"
)

// loadSpec 描述一次写入负载。
type loadSpec struct {
	db          string
	devices     []device
	batchRows   int
	concurrency int
	totalRows   int
	start       time.Time // 每个设备的时间戳从 start 起按秒递增
	perTable    int       // 每批每个子表的行数，0 表示 max(1, batchRows/100)
	columns     []string
	row         func(ts time.Time, i int) []any
}

// loadResult 是负载结果。
type loadResult struct {
	rows    int64
	errs    int64
	elapsed time.Duration
	lat     *latencies
}

func (r loadResult) rowsPerSec() float64 { return float64(r.rows) / r.elapsed.Seconds() }

// runLoad 按 spec 并发写入：设备均分给各个写协程，每批覆盖若干设备，每个设备若干行（时间戳不重复）。
func runLoad(t testing.TB, c *tdx.Client, spec loadSpec) loadResult {
	t.Helper()
	if spec.columns == nil {
		spec.columns, spec.row = propColumns, propRow
	}
	rowsPerTable := max(1, spec.batchRows/100)
	if spec.perTable > 0 {
		rowsPerTable = spec.perTable
	}
	tablesPerBatch := spec.batchRows / rowsPerTable
	batchesTotal := spec.totalRows / spec.batchRows
	var (
		res     = loadResult{lat: &latencies{}}
		wg      sync.WaitGroup
		started = time.Now()
	)
	for g := range spec.concurrency {
		// 批次静态分配：协程 g 负责 batchesTotal/concurrency 批（余数分给前几个协程），设备也按 g 均分
		myBatches := batchesTotal / spec.concurrency
		if g < batchesTotal%spec.concurrency {
			myBatches++
		}
		mine := make([]device, 0, len(spec.devices)/spec.concurrency+1)
		for i := g; i < len(spec.devices); i += spec.concurrency {
			mine = append(mine, spec.devices[i])
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			seq := make([]int, len(mine))
			cursor := 0
			for range myBatches {
				b := &tdx.Batch{DB: spec.db, STable: "prop_bench", Kind: "prop", TagNames: tagNames, Columns: spec.columns}
				for range min(tablesPerBatch, len(mine)) {
					d := cursor % len(mine)
					cursor++
					rows := make([][]any, rowsPerTable)
					for r := range rows {
						rows[r] = spec.row(spec.start.Add(time.Duration(seq[d])*time.Second), seq[d])
						seq[d]++
					}
					b.Tables = append(b.Tables, tdx.TableRows{Name: mine[d].table, Tags: mine[d].tags, Rows: rows})
				}
				t0 := time.Now()
				wr, err := c.WriteBatch(context.Background(), b)
				res.lat.add(time.Since(t0))
				if err != nil {
					atomic.AddInt64(&res.errs, 1)
					t.Logf("写入失败: %v", err)
					continue
				}
				atomic.AddInt64(&res.rows, int64(wr.Rows))
			}
		}()
	}
	wg.Wait()
	res.elapsed = time.Since(started)
	return res
}

func countRows(t testing.TB, c *tdx.Client, db, table string) int64 {
	t.Helper()
	var n int64
	require.NoError(t, c.DB().QueryRowContext(context.Background(),
		"SELECT COUNT(*) FROM `"+db+"`.`"+table+"`").Scan(&n))
	return n
}

// Test1Throughput 验证 1：不同批量、不同并发下的 STMT2 写入吞吐。
func Test1Throughput(t *testing.T) {
	c := newClient(t, 16)
	db := newDB(t, c, tdx.DatabaseOptions{CacheModel: tdx.CacheModelBoth, VGroups: 4})
	_, err := c.EnsureSuperTable(t.Context(), propStable(db))
	require.NoError(t, err)
	devices := makeDevices(t, "p", 2000)
	start := time.Now().Add(-300 * 24 * time.Hour).Truncate(time.Second)
	// 预热：每个设备一行，子表全部自动创建，之后的吞吐不含建表开销
	warm := runLoad(t, c, loadSpec{db: db, devices: devices, batchRows: 1000, concurrency: 4, totalRows: 2000, start: start})
	require.Zero(t, warm.errs)

	var total int64 = 2000
	offset := 1
	for _, batch := range []int{100, 500, 1000, 5000} {
		for _, conc := range []int{1, 4, 8, 16} {
			rows := 200_000
			if conc == 1 && batch == 100 {
				rows = 50_000
			}
			r := runLoad(t, c, loadSpec{
				db: db, devices: devices, batchRows: batch, concurrency: conc, totalRows: rows,
				start: start.Add(time.Duration(offset) * 1000 * time.Second),
			})
			offset += rows/len(devices) + 1
			total += r.rows
			require.Zero(t, r.errs)
			report(t, "1-throughput", "batch=%d conc=%d rows=%d rows/s=%.0f p50=%s p99=%s",
				batch, conc, r.rows, r.rowsPerSec(), ms(r.lat.pct(0.5)), ms(r.lat.pct(0.99)))
		}
	}
	assert.Equal(t, total, countRows(t, c, db, "prop_bench"), "写入行数与查询行数一致（无丢失、无重复）")

	// WAL_LEVEL 对比（TD-08）：批量 1000、并发 8，两种级别交替各跑 3 轮，降低共享主机上的噪声
	walDB := map[int]string{}
	for _, wal := range []int{1, 2} {
		walDB[wal] = newDB(t, c, tdx.DatabaseOptions{CacheModel: tdx.CacheModelBoth, VGroups: 4, WALLevel: wal})
		_, err := c.EnsureSuperTable(t.Context(), propStable(walDB[wal]))
		require.NoError(t, err)
		runLoad(t, c, loadSpec{db: walDB[wal], devices: devices, batchRows: 1000, concurrency: 4, totalRows: 2000, start: start})
	}
	for round := range 3 {
		for _, wal := range []int{1, 2} {
			r := runLoad(t, c, loadSpec{
				db: walDB[wal], devices: devices, batchRows: 1000, concurrency: 8, totalRows: 500_000,
				start: start.Add(time.Duration(round+1) * 24 * time.Hour),
			})
			require.Zero(t, r.errs)
			report(t, "1-wal", "round=%d wal_level=%d batch=1000 conc=8 rows=%d rows/s=%.0f p50=%s p99=%s",
				round+1, wal, r.rows, r.rowsPerSec(), ms(r.lat.pct(0.5)), ms(r.lat.pct(0.99)))
		}
	}
}

// Test2AutoCreate 验证 2：USING … TAGS 自动建子表。
func Test2AutoCreate(t *testing.T) {
	c := newClient(t, 4)
	db := newDB(t, c, tdx.DatabaseOptions{VGroups: 4})
	_, err := c.EnsureSuperTable(t.Context(), propStable(db))
	require.NoError(t, err)
	devices := makeDevices(t, "p", 10_000)
	start := time.Now().Add(-24 * time.Hour).Truncate(time.Second)

	// 每批 1000 张子表各 1 行，5 个协程各写 2 批（各自 2000 个设备）：首次写入全部触发自动建表；第二轮写入同样的子表作为对照
	create := runLoad(t, c, loadSpec{
		db: db, devices: devices, batchRows: 1000, perTable: 1, concurrency: 5, totalRows: 10_000, start: start,
	})
	require.Zero(t, create.errs)
	existing := runLoad(t, c, loadSpec{
		db: db, devices: devices, batchRows: 1000, perTable: 1, concurrency: 5, totalRows: 10_000, start: start.Add(time.Hour),
	})
	require.Zero(t, existing.errs)

	var tables int64
	require.NoError(t, c.DB().QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM information_schema.ins_tables WHERE db_name = '"+db+"' AND stable_name = 'prop_bench'").
		Scan(&tables))
	assert.EqualValues(t, 10_000, tables)

	// 抽样核对标签；对已存在的子表传入不同标签：写入成功，标签不变
	d := devices[1234]
	_, err = c.WriteBatch(t.Context(), &tdx.Batch{
		DB: db, STable: "prop_bench", Kind: "prop", TagNames: tagNames, Columns: []string{"ts", "c_mode"},
		Tables: []tdx.TableRows{{Name: d.table, Tags: []string{tenantID, productID, devices[0].id}, Rows: [][]any{
			{start.Add(2 * time.Hour), 1},
		}}},
	})
	require.NoError(t, err)
	var gotDevice string
	require.NoError(t, c.DB().QueryRowContext(t.Context(),
		"SELECT device_id FROM `"+db+"`.`prop_bench` WHERE tbname = '"+d.table+"' LIMIT 1").Scan(&gotDevice))
	assert.Equal(t, d.id, gotDevice)
	report(t, "2-autocreate", "tables=%d create_rows/s=%.0f existing_rows/s=%.0f create_p99=%s existing_p99=%s "+
		"tag_change_on_existing=ignored", tables, create.rowsPerSec(), existing.rowsPerSec(),
		ms(create.lat.pct(0.99)), ms(existing.lat.pct(0.99)))
}

// Test3AddColumnUnderLoad 验证 3：持续写入时执行 ADD COLUMN / MODIFY COLUMN。
func Test3AddColumnUnderLoad(t *testing.T) {
	c := newClient(t, 8)
	db := newDB(t, c, tdx.DatabaseOptions{VGroups: 4, CacheModel: tdx.CacheModelBoth})
	_, err := c.EnsureSuperTable(t.Context(), propStable(db))
	require.NoError(t, err)
	devices := makeDevices(t, "p", 800)
	start := time.Now().Add(-24 * time.Hour).Truncate(time.Second)
	runLoad(t, c, loadSpec{db: db, devices: devices, batchRows: 800, concurrency: 4, totalRows: 800, start: start})

	type sample struct {
		at  time.Time
		lat time.Duration
		err error
	}
	var (
		mu      sync.Mutex
		samples []sample
		stop    atomic.Bool
		wg      sync.WaitGroup
	)
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			mine := devices[g*100 : (g+1)*100]
			for i := 1; !stop.Load(); i++ {
				b := &tdx.Batch{DB: db, STable: "prop_bench", Kind: "prop", TagNames: tagNames, Columns: propColumns}
				for _, d := range mine {
					rows := make([][]any, 5)
					for r := range rows {
						rows[r] = propRow(start.Add(time.Duration(i*5+r)*time.Second), i)
					}
					b.Tables = append(b.Tables, tdx.TableRows{Name: d.table, Tags: d.tags, Rows: rows})
				}
				t0 := time.Now()
				_, err := c.WriteBatch(context.Background(), b)
				mu.Lock()
				samples = append(samples, sample{at: t0, lat: time.Since(t0), err: err})
				mu.Unlock()
			}
		}()
	}
	waitFor(3 * time.Second)
	ddlStart := time.Now()
	var ddlLat latencies
	for i := 1; i <= 5; i++ {
		t0 := time.Now()
		added, err := c.AddColumns(t.Context(), db, "prop_bench", []tdx.Column{{Name: fmt.Sprintf("c_new%d", i), Type: tdx.TypeDouble}})
		require.NoError(t, err)
		require.Len(t, added, 1)
		ddlLat.add(time.Since(t0))
	}
	t0 := time.Now()
	_, err = c.AddColumns(t.Context(), db, "prop_bench", []tdx.Column{{Name: "c_label", Type: tdx.Varchar(64)}})
	require.NoError(t, err)
	ddlLat.add(time.Since(t0))
	ddlEnd := time.Now()
	waitFor(3 * time.Second)
	stop.Store(true)
	wg.Wait()

	var before, during, after latencies
	errs := 0
	for _, s := range samples {
		if s.err != nil {
			errs++
			t.Logf("写入错误: %v", s.err)
		}
		switch {
		case s.at.Before(ddlStart):
			before.add(s.lat)
		case s.at.Before(ddlEnd.Add(time.Second)):
			during.add(s.lat)
		default:
			after.add(s.lat)
		}
	}
	assert.Zero(t, errs, "加列对调用方透明（缓存语句的 0x061B 由 tdx 自动重新 prepare）")

	// 新列立即可写（新的列集合对应新语句）
	_, err = c.WriteBatch(t.Context(), &tdx.Batch{
		DB: db, STable: "prop_bench", Kind: "prop", TagNames: tagNames, Columns: []string{"ts", "c_new5", "c_label"},
		Tables: []tdx.TableRows{{Name: devices[0].table, Tags: devices[0].tags, Rows: [][]any{
			{start.Add(-time.Hour), 1.5, "a label longer than thirty-two bytes!"},
		}}},
	})
	require.NoError(t, err)
	report(t, "3-addcolumn", "batches=%d errors=%d ddl=6 ddl_p50=%s ddl_max=%s "+
		"write_p99_before=%s write_p99_during=%s write_max_during=%s write_p99_after=%s",
		len(samples), errs, ms(ddlLat.pct(0.5)), ms(ddlLat.maxD()),
		ms(before.pct(0.99)), ms(during.pct(0.99)), ms(during.maxD()), ms(after.pct(0.99)))

	rawStmtAfterSchemaChange(t, db)
}

// rawStmtAfterSchemaChange 直接用 ws/unified 观察缓存语句在结构变更后的行为（不经 tdx 的自动刷新）。
func rawStmtAfterSchemaChange(t *testing.T, db string) {
	t.Helper()
	cfg := unified.NewConfig([]string{"ws://" + shared.td1.Endpoint + "/ws"})
	cfg.User, cfg.Passwd, cfg.DbName = testutil.TDengineUser, testutil.TDenginePassword, db
	conn, err := unified.NewConnector(cfg, "/ws")
	require.NoError(t, err)
	cl, err := conn.Connect()
	require.NoError(t, err)
	defer cl.Close()
	exec(t, newClient(t, 1), "CREATE STABLE `"+db+"`.`raw` (ts TIMESTAMP, a INT, s VARCHAR(8)) TAGS (tenant_id VARCHAR(32))")
	st, err := cl.InitStmt(0)
	require.NoError(t, err)
	require.NoError(t, st.Prepare(0, "INSERT INTO ? USING `"+db+"`.`raw` (tenant_id) TAGS (?) (ts, a, s) VALUES (?, ?, ?)"))
	now := time.Now().UTC().Truncate(time.Millisecond)
	bind := func(ts time.Time, s string) error {
		if err := st.Bind([]*commonstmt.TaosStmt2BindData{{
			TableName: "raw_1", Tags: []driver.Value{tenantID}, Cols: [][]driver.Value{{ts}, {int32(1)}, {s}},
		}}); err != nil {
			return err
		}
		_, err := st.Exec(0)
		return err
	}
	require.NoError(t, bind(now, "a"))
	exec(t, newClient(t, 1), "ALTER STABLE `"+db+"`.`raw` ADD COLUMN b INT")
	errAdd := bind(now.Add(time.Second), "b")
	exec(t, newClient(t, 1), "ALTER STABLE `"+db+"`.`raw` MODIFY COLUMN s VARCHAR(32)")
	errWide := bind(now.Add(2*time.Second), "longer than eight")
	errAfter := bind(now.Add(3*time.Second), "short")
	report(t, "3-raw-stmt", "after_add_column=%q after_modify_wider_value=%q next_exec_same_stmt=%q",
		fmt.Sprint(errAdd), fmt.Sprint(errWide), fmt.Sprint(errAfter))
}

// Test4CompositeKey 验证 4：复合主键 (ts, mid) 的覆盖与共存语义。
func Test4CompositeKey(t *testing.T) {
	c := newClient(t, 1)
	db := newDB(t, c, tdx.DatabaseOptions{})
	_, err := c.EnsureSuperTable(t.Context(), tdx.SuperTable{DB: db, Name: "event", Tags: deviceTags(), Columns: []tdx.Column{
		{Name: "ts", Type: tdx.TypeTimestamp},
		{Name: "mid", Type: tdx.Varchar(32), PrimaryKey: true},
		{Name: "event_id", Type: tdx.Varchar(64)},
		{Name: "params", Type: tdx.Varchar(256)},
	}})
	require.NoError(t, err)
	d := makeDevices(t, "ev", 1)[0]
	ts := time.Now().UTC().Truncate(time.Millisecond)
	write := func(rows ...[]any) error {
		_, err := c.WriteBatch(t.Context(), &tdx.Batch{
			DB: db, STable: "event", Kind: "event", TagNames: tagNames, Columns: []string{"ts", "mid", "event_id", "params"},
			Tables: []tdx.TableRows{{Name: d.table, Tags: d.tags, Rows: rows}},
		})
		return err
	}
	rowsOf := func() map[string]string {
		out := map[string]string{}
		rows, err := c.DB().QueryContext(t.Context(), "SELECT mid, event_id, params FROM `"+db+"`.`"+d.table+"`")
		require.NoError(t, err)
		defer rows.Close()
		for rows.Next() {
			var mid string
			var ev, params sql.NullString
			require.NoError(t, rows.Scan(&mid, &ev, &params))
			out[mid] = ev.String + "|" + params.String
		}
		require.NoError(t, rows.Err())
		return out
	}
	require.NoError(t, write([]any{ts, "m1", "e1", "v1"}, []any{ts, "m2", "e2", "v2"}, []any{ts, "m1", "e1", "v1-dup-in-batch"}))
	inBatch := rowsOf()
	require.NoError(t, write([]any{ts, "m1", "e1", "v1-redelivered"}))
	redelivered := rowsOf()
	require.NoError(t, write([]any{ts, "m2", nil, "v2-null-event-id"}))
	nullCol := rowsOf()
	errNullKey := write([]any{ts, nil, "e3", "v3"})
	code, _ := tdx.ServerCode(errNullKey)

	assert.Equal(t, map[string]string{"m1": "e1|v1-dup-in-batch", "m2": "e2|v2"}, inBatch)
	assert.Equal(t, "e1|v1-redelivered", redelivered["m1"])
	assert.Equal(t, "|v2-null-event-id", nullCol["m2"])
	assert.True(t, errors.Is(errNullKey, tdx.ErrInvalidData))
	report(t, "4-composite-key", "same_ts_diff_mid=coexist rows=%d dup_in_batch=last_wins redelivery=overwrite "+
		"bound_null_non_key=overwritten_null null_key=rejected(0x%X,%s)", len(inBatch), code, errorx.ReasonOf(errNullKey))
}

// Test5PartialColumns 验证 5：无复合主键的属性表在同一 ts 只写部分列时，其他列是置 NULL 还是保留。
func Test5PartialColumns(t *testing.T) {
	c := newClient(t, 1)
	for _, cm := range []string{tdx.CacheModelBoth, tdx.CacheModelNone} {
		t.Run(cm, func(t *testing.T) {
			db := newDB(t, c, tdx.DatabaseOptions{CacheModel: cm})
			_, err := c.EnsureSuperTable(t.Context(), tdx.SuperTable{
				DB: db, Name: "prop_bench", Tags: deviceTags(),
				Columns: []tdx.Column{
					{Name: "ts", Type: tdx.TypeTimestamp},
					{Name: "c_a", Type: tdx.TypeInt},
					{Name: "c_b", Type: tdx.TypeInt},
					{Name: "c_s", Type: tdx.Varchar(16)},
				},
			})
			require.NoError(t, err)
			d := makeDevices(t, "p", 1)[0]
			ts := time.Now().UTC().Truncate(time.Millisecond)
			write := func(cols []string, row ...any) {
				t.Helper()
				_, err := c.WriteBatch(t.Context(), &tdx.Batch{
					DB: db, STable: "prop_bench", Kind: "prop", TagNames: tagNames, Columns: cols,
					Tables: []tdx.TableRows{{Name: d.table, Tags: d.tags, Rows: [][]any{row}}},
				})
				require.NoError(t, err)
			}
			read := func(q string) string {
				t.Helper()
				var a, b sql.NullInt64
				var s sql.NullString
				require.NoError(t, c.DB().QueryRowContext(t.Context(), fmt.Sprintf(q, "`"+db+"`.`"+d.table+"`")).Scan(&a, &b, &s))
				return fmt.Sprintf("%s,%s,%s", nullable(a.Valid, a.Int64), nullable(b.Valid, b.Int64), nullStr(s))
			}
			const (
				qRow     = "SELECT c_a, c_b, c_s FROM %s"
				qLastRow = "SELECT LAST_ROW(c_a), LAST_ROW(c_b), LAST_ROW(c_s) FROM %s"
				qLast    = "SELECT LAST(c_a), LAST(c_b), LAST(c_s) FROM %s"
			)
			write([]string{"ts", "c_a", "c_b", "c_s"}, ts, 1, 2, "x")
			_ = read(qLastRow) // 填充最新值缓存
			write([]string{"ts", "c_b"}, ts, 20)
			subset := read(qRow)
			subsetLastRow := read(qLastRow)
			exec(t, c, "FLUSH DATABASE `"+db+"`")
			write([]string{"ts", "c_s"}, ts, "y")
			afterFlush := read(qRow)
			afterFlushLastRow := read(qLastRow)
			write([]string{"ts", "c_a", "c_b", "c_s"}, ts, nil, 30, nil)
			boundNull := read(qRow)
			boundNullLastRow := read(qLastRow)
			boundNullLast := read(qLast)
			// 对照：在新的 ts 只写部分列（常规的部分上报）
			write([]string{"ts", "c_b"}, ts.Add(time.Second), 40)
			newTSLastRow := read(qLastRow)
			newTSLast := read(qLast)

			assert.Equal(t, "1,20,x", subset, "未列出的列保留")
			assert.Equal(t, "1,20,y", afterFlush, "落盘后再部分写入，未列出的列仍保留")
			assert.Equal(t, "NULL,30,NULL", boundNull, "绑定 NULL 的列被覆盖为 NULL")
			report(t, "5-partial-columns", "cachemodel=%s subset_write=%s subset_last_row=%s after_flush=%s "+
				"after_flush_last_row=%s bound_null=%s bound_null_last_row=%s bound_null_last=%s "+
				"new_ts_subset_last_row=%s new_ts_subset_last=%s",
				cm, subset, subsetLastRow, afterFlush, afterFlushLastRow, boundNull, boundNullLastRow, boundNullLast,
				newTSLastRow, newTSLast)
		})
	}
}

func nullable(valid bool, v int64) string {
	if !valid {
		return "NULL"
	}
	return fmt.Sprint(v)
}

func nullStr(s sql.NullString) string {
	if !s.Valid {
		return "NULL"
	}
	return s.String
}

// Test6LastCacheLatency 验证 6：不同 CACHEMODEL 下 LAST / LAST_ROW 查询延迟。
// 200 设备 × 20 000 行（1 分钟间隔，约 14 天，DURATION 1d 即十几个数据文件组）；c_label 只在每个设备最早的
// 100 行有值，用于观察「稀疏列的 LAST 需要向前回溯多个文件」时缓存的作用。
func Test6LastCacheLatency(t *testing.T) {
	c := newClient(t, 8)
	devices := makeDevices(t, "p", 200)
	start := time.Now().Add(-15 * 24 * time.Hour).Truncate(time.Minute)
	rng := rand.New(rand.NewPCG(1, 2))
	row := func(ts time.Time, i int) []any {
		r := propRow(start.Add(ts.Sub(start)*60), i)
		if i >= 100 {
			r[len(r)-1] = nil
		}
		return r
	}
	for _, cm := range []string{tdx.CacheModelNone, tdx.CacheModelLastRow, tdx.CacheModelLastValue, tdx.CacheModelBoth} {
		db := newDB(t, c, tdx.DatabaseOptions{CacheModel: cm, KeepDays: 30, DurationDays: 1, VGroups: 2})
		_, err := c.EnsureSuperTable(t.Context(), propStable(db))
		require.NoError(t, err)
		r := runLoad(t, c, loadSpec{
			db: db, devices: devices, batchRows: 2000, perTable: 100, concurrency: 8, totalRows: 4_000_000,
			start: start, columns: propColumns, row: row,
		})
		require.Zero(t, r.errs)
		exec(t, c, "FLUSH DATABASE `"+db+"`")

		measure := func(name, q string, n int, perDevice bool) {
			var lat latencies
			for i := range n {
				target := "`" + db + "`.`prop_bench`"
				if perDevice {
					target = "`" + db + "`.`" + devices[rng.IntN(len(devices))].table + "`"
				}
				sqlText := fmt.Sprintf(q, target)
				t0 := time.Now()
				drain(t, c, sqlText)
				if i > 0 { // 第一次为冷启动，不计入
					lat.add(time.Since(t0))
				}
			}
			report(t, "6-last-latency", "cachemodel=%s query=%s p50=%s p99=%s", cm, name, ms(lat.pct(0.5)), ms(lat.pct(0.99)))
		}
		measure("device_last_row", "SELECT LAST_ROW(c_temperature), LAST_ROW(c_mode) FROM %s", 201, true)
		measure("device_last_dense", "SELECT LAST(c_temperature), LAST(c_mode) FROM %s", 201, true)
		measure("device_last_sparse", "SELECT LAST(c_label) FROM %s", 201, true)
		measure("device_last_sparse_with_range", "SELECT LAST(c_label) FROM %s WHERE ts >= NOW() - 30d", 201, true)
		measure("device_last_tenant_range", "SELECT LAST(c_temperature), LAST(c_label) FROM %s WHERE tenant_id = '"+
			tenantID+"' AND ts >= NOW() - 30d", 201, true)
		measure("all_last_row", "SELECT tbname, LAST_ROW(c_temperature) FROM %s PARTITION BY tbname", 21, false)
		measure("all_last_row_tenant", "SELECT tbname, LAST_ROW(c_temperature) FROM %s WHERE tenant_id = '"+
			tenantID+"' PARTITION BY tbname SLIMIT 1000", 21, false)
		measure("all_last_sparse", "SELECT tbname, LAST(c_label) FROM %s PARTITION BY tbname", 21, false)
		measure("all_last_row_tbname_in", "SELECT tbname, LAST_ROW(c_temperature) FROM %s WHERE tbname IN ("+
			tableList(devices)+") PARTITION BY tbname SLIMIT 1000", 21, false)
		measure("all_last_row_device_in", "SELECT tbname, LAST_ROW(c_temperature) FROM %s WHERE tenant_id = '"+tenantID+
			"' AND device_id IN ("+deviceList(devices)+") PARTITION BY tbname SLIMIT 1000", 21, false)
		measure("all_last_tenant_with_range", "SELECT tbname, LAST(c_temperature) FROM %s WHERE tenant_id = '"+tenantID+
			"' AND ts >= NOW() - 30d PARTITION BY tbname SLIMIT 1000", 21, false)
	}
}

// drain 执行查询并读完全部结果。
func drain(t *testing.T, c *tdx.Client, sqlText string) {
	t.Helper()
	rows, err := c.DB().QueryContext(t.Context(), sqlText)
	require.NoError(t, err, sqlText)
	defer rows.Close()
	for rows.Next() {
	}
	require.NoError(t, rows.Err())
}

func tableList(ds []device) string {
	parts := make([]string, len(ds))
	for i, d := range ds {
		parts[i] = "'" + d.table + "'"
	}
	return strings.Join(parts, ", ")
}

func deviceList(ds []device) string {
	parts := make([]string, len(ds))
	for i, d := range ds {
		parts[i] = "'" + d.id + "'"
	}
	return strings.Join(parts, ", ")
}

// Test7Keep 验证 7：KEEP 的写入行为与参数约束。
func Test7Keep(t *testing.T) {
	c := newClient(t, 1)
	_, err := c.DB().ExecContext(t.Context(), "CREATE DATABASE spike_keep_bad KEEP 2d DURATION 1d")
	badCode, _ := tdx.ServerCode(err)
	require.Error(t, err)

	db := newDB(t, c, tdx.DatabaseOptions{KeepDays: 3, DurationDays: 1})
	_, err = c.EnsureSuperTable(t.Context(), propStable(db))
	require.NoError(t, err)
	d := makeDevices(t, "p", 1)[0]
	now := time.Now().UTC().Truncate(time.Millisecond)
	write := func(notBefore time.Time, ts ...time.Time) (tdx.WriteResult, error) {
		rows := make([][]any, len(ts))
		for i, x := range ts {
			rows[i] = propRow(x, i)
		}
		return c.WriteBatch(t.Context(), &tdx.Batch{
			DB: db, STable: "prop_bench", Kind: "prop", TagNames: tagNames, Columns: propColumns, NotBefore: notBefore,
			Tables: []tdx.TableRows{{Name: d.table, Tags: d.tags, Rows: rows}},
		})
	}
	_, errOld := write(time.Time{}, now.Add(-4*24*time.Hour))
	oldCode, _ := tdx.ServerCode(errOld)
	_, errInKeep := write(time.Time{}, now.Add(-2*24*time.Hour))
	_, errMixed := write(time.Time{}, now.Add(-4*24*time.Hour), now.Add(-time.Hour))
	filtered, errFiltered := write(now.Add(-3*24*time.Hour), now.Add(-4*24*time.Hour), now.Add(-time.Minute))
	_, errFuture := write(time.Time{}, now.Add(10*365*24*time.Hour))
	_, errCompact := c.DB().ExecContext(t.Context(), "COMPACT DATABASE `"+db+"`")
	compactCode, _ := tdx.ServerCode(errCompact)

	assert.ErrorIs(t, errOld, tdx.ErrExpired)
	assert.NoError(t, errInKeep)
	assert.ErrorIs(t, errMixed, tdx.ErrExpired, "混入一行过期数据，整批被拒绝")
	require.NoError(t, errFiltered)
	assert.Equal(t, 1, filtered.Expired)
	assert.Equal(t, 1, filtered.Rows)
	report(t, "7-keep", "keep<3*duration=rejected(0x%X) older_than_keep=rejected(0x%X,%s) within_keep=ok "+
		"mixed_batch=whole_batch_rejected notbefore_filter=expired:%d,written:%d future_10y_accepted=%v compact=0x%X(%v)",
		badCode, oldCode, errorx.ReasonOf(errOld), filtered.Expired, filtered.Rows, errFuture == nil,
		compactCode, errCompact)
}

// failoverRun 在 endpoints 上持续写入与查询，运行 fault 注入故障，返回统计结果。
type failoverStats struct {
	written, inDB, writeErrs, queries, queryErrs int64
	maxLat                                       time.Duration
	viaAdapter2                                  int // 故障前经由被注入故障的 adapter 的连接数
}

func failoverRun(t *testing.T, c *tdx.Client, db string, before, after time.Duration, fault func(),
	connsVia func() int, writeTimeout time.Duration,
) failoverStats {
	t.Helper()
	devices := makeDevices(t, "p", 10)
	start := time.Now().Add(-24 * time.Hour).Truncate(time.Second)
	var (
		written, writeErrs, queryErrs, queries atomic.Int64
		lat                                    latencies
		stop                                   atomic.Bool
		wg                                     sync.WaitGroup
	)
	wg.Add(2)
	go func() { // 写入：每批 10 设备 × 10 行，时间戳唯一；失败的批次重写同样的时间戳（覆盖写幂等）
		defer wg.Done()
		for i := 0; !stop.Load(); i++ {
			b := &tdx.Batch{DB: db, STable: "prop_bench", Kind: "prop", TagNames: tagNames, Columns: propColumns}
			for _, d := range devices {
				rows := make([][]any, 10)
				for r := range rows {
					rows[r] = propRow(start.Add(time.Duration(i*10+r)*time.Second), i)
				}
				b.Tables = append(b.Tables, tdx.TableRows{Name: d.table, Tags: d.tags, Rows: rows})
			}
			t0 := time.Now()
			ctx, cancel := context.Background(), context.CancelFunc(func() {})
			if writeTimeout > 0 {
				ctx, cancel = context.WithTimeout(ctx, writeTimeout)
			}
			res, err := c.WriteBatch(ctx, b)
			cancel()
			lat.add(time.Since(t0))
			if err != nil {
				writeErrs.Add(1)
				t.Logf("写入失败（%s）: %v", ms(time.Since(t0)), err)
				i--
				continue
			}
			written.Add(int64(res.Rows))
		}
	}()
	go func() { // 查询
		defer wg.Done()
		for !stop.Load() {
			var n int64
			err := c.DB().QueryRowContext(context.Background(), "SELECT COUNT(*) FROM `"+db+"`.`prop_bench`").Scan(&n)
			queries.Add(1)
			if err != nil {
				queryErrs.Add(1)
				t.Logf("查询失败: %v", err)
			}
			waitFor(50 * time.Millisecond)
		}
	}()
	waitFor(before)
	st := failoverStats{viaAdapter2: connsVia()}
	fault()
	waitFor(after)
	stop.Store(true)
	wg.Wait()
	st.written, st.writeErrs, st.queries, st.queryErrs = written.Load(), writeErrs.Load(), queries.Load(), queryErrs.Load()
	st.maxLat = lat.maxD()
	st.inDB = countRows(t, c, db, "prop_bench")
	return st
}

// connectionsFrom 统计 taosd 上来自指定容器 IP 的连接数，用于确认客户端确实经由该容器的 taosAdapter 访问。
func connectionsFrom(t *testing.T, c *tdx.Client, ctr *testutil.TDengine) int {
	t.Helper()
	ip, err := ctr.Container.ContainerIP(context.Background())
	if err != nil || ip == "" {
		return -1
	}
	rows, err := c.DB().QueryContext(context.Background(), "SELECT * FROM performance_schema.perf_connections")
	require.NoError(t, err)
	defer rows.Close()
	cols, err := rows.Columns()
	require.NoError(t, err)
	n := 0
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		require.NoError(t, rows.Scan(ptrs...))
		for _, v := range vals {
			if strings.Contains(fmt.Sprint(v), ip) {
				n++
				break
			}
		}
	}
	require.NoError(t, rows.Err())
	return n
}

// Test7bPrivileges 补充验证（TD-52）：社区版能否按库授权，普通账号默认有哪些权限。
func Test7bPrivileges(t *testing.T) {
	root := newClient(t, 1)
	db := newDB(t, root, tdx.DatabaseOptions{})
	const userPass = "Us3r#Spike2026"
	exec(t, root, "CREATE USER spike_user PASS '"+userPass+"' SYSINFO 0")
	t.Cleanup(func() { _, _ = root.DB().ExecContext(context.Background(), "DROP USER spike_user") })
	_, errGrant := root.DB().ExecContext(t.Context(), "GRANT READ ON `"+db+"`.* TO spike_user")

	cfg := tdx.DefaultConfig()
	cfg.Endpoints = []string{shared.td1.Endpoint}
	cfg.User, cfg.Password = "spike_user", userPass
	user, err := tdx.Open(t.Context(), cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = user.Close() })

	d := makeDevices(t, "p", 1)[0]
	batch := &tdx.Batch{
		DB: db, STable: "prop_bench", Kind: "prop", TagNames: tagNames, Columns: []string{"ts", "c_mode"},
		Tables: []tdx.TableRows{{Name: d.table, Tags: d.tags, Rows: [][]any{{time.Now().UTC(), 1}}}},
	}
	outcome := func(err error) string {
		if err == nil {
			return "allowed"
		}
		if code, ok := tdx.ServerCode(err); ok {
			return fmt.Sprintf("denied(0x%X)", code)
		}
		return "error(" + err.Error() + ")"
	}
	_, errCreate := user.EnsureSuperTable(t.Context(), propStable(db))
	_, errAdd := user.AddColumns(t.Context(), db, "prop_bench", []tdx.Column{{Name: "c_extra", Type: tdx.TypeInt}})
	_, errWrite := user.WriteBatch(t.Context(), batch)
	var n int64
	errRead := user.DB().QueryRowContext(t.Context(), "SELECT COUNT(*) FROM `"+db+"`.`prop_bench`").Scan(&n)
	errDrop := user.DropTables(t.Context(), db, []string{d.table})
	_, errCreateDB := user.DB().ExecContext(t.Context(), "CREATE DATABASE IF NOT EXISTS spike_by_user")
	_, _ = root.DB().ExecContext(context.Background(), "DROP DATABASE IF EXISTS spike_by_user")
	_, errDropDB := user.DB().ExecContext(t.Context(), "DROP DATABASE IF EXISTS spike_nonexistent")

	report(t, "7b-privileges", "grant=%s; plain_user(SYSINFO 0): create_stable=%s add_column=%s write=%s read=%s "+
		"drop_table=%s create_database=%s drop_database=%s",
		outcome(errGrant), outcome(errCreate), outcome(errAdd), outcome(errWrite), outcome(errRead),
		outcome(errDrop), outcome(errCreateDB), outcome(errDropDB))
}

// Test8Failover 验证 8：多个 taosAdapter 端点的故障切换（单个 taosd + 两个 taosAdapter）。
func Test8Failover(t *testing.T) {
	// (a) 首次连接：第一个端点不可用时自动尝试下一个
	t0 := time.Now()
	fallback := newClient(t, 1, "127.0.0.1:1", shared.td1.Endpoint)
	require.NoError(t, fallback.Checker().Check(t.Context()))
	openFallback := time.Since(t0)
	report(t, "8-failover", "scenario=initial_connect first_endpoint=unreachable open=%s", ms(openFallback))

	// (b) 运行中 adapter 进程停止（连接被关闭）：优先连接 adapter2，写入过程中 docker stop
	c := newClient(t, 2, shared.adapter2.Endpoint, shared.td1.Endpoint)
	db := newDB(t, c, tdx.DatabaseOptions{})
	_, err := c.EnsureSuperTable(t.Context(), propStable(db))
	require.NoError(t, err)
	stopTimeout := 5 * time.Second
	st := failoverRun(t, c, db, 3*time.Second, 5*time.Second, func() {
		require.NoError(t, shared.adapter2.Container.Stop(context.Background(), &stopTimeout))
	}, func() int { return connectionsFrom(t, c, shared.adapter2) }, 0)
	assertComplete(t, st)
	report(t, "8-failover", "scenario=adapter_stop conns_via_adapter2_before=%d rows_ok=%d rows_in_db=%d "+
		"write_errors=%d write_max_latency=%s queries=%d query_errors=%d",
		st.viaAdapter2, st.written, st.inDB, st.writeErrs, ms(st.maxLat), st.queries, st.queryErrs)

	// (c) 运行中 adapter 假死（docker pause：TCP 连接保持但无响应），客户端 ReadTimeout=5s。使用新的 adapter3 容器。
	adapter3, err := testutil.StartTDengine(context.Background(), testutil.WithTDengineNetwork(shared.nw, "adapter3"),
		testutil.WithAdapterOnly("td1:6030"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = adapter3.Terminate(context.Background()) })
	cfg := tdx.DefaultConfig()
	cfg.Endpoints = []string{adapter3.Endpoint, shared.td1.Endpoint}
	cfg.User, cfg.Password = testutil.TDengineUser, testutil.TDenginePassword
	cfg.ReadTimeout = 5 * time.Second
	cfg.ReconnectInterval = 200 * time.Millisecond
	cfg.RetryBackoff = 50 * time.Millisecond
	hung, err := tdx.Open(t.Context(), cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = hung.Close() })
	id := adapter3.Container.GetContainerID()
	for _, timeout := range []time.Duration{0, 8 * time.Second} {
		if timeout > 0 {
			// 第二轮：恢复 adapter3 后重新建立客户端（优先连接 adapter3），每批写入带 8s 超时
			hung, err = tdx.Open(t.Context(), cfg, tdx.Deps{})
			require.NoError(t, err)
			t.Cleanup(func() { _ = hung.Close() })
		}
		db2 := newDB(t, hung, tdx.DatabaseOptions{})
		_, err = hung.EnsureSuperTable(t.Context(), propStable(db2))
		require.NoError(t, err)
		st = failoverRun(t, hung, db2, 3*time.Second, 15*time.Second, func() { docker(t, "pause", id) },
			func() int { return connectionsFrom(t, hung, adapter3) }, timeout)
		docker(t, "unpause", id)
		assertComplete(t, st)
		report(t, "8-failover", "scenario=adapter_hang(pause) read_timeout=5s write_ctx_timeout=%s conns_via_adapter3_before=%d "+
			"rows_ok=%d rows_in_db=%d write_errors=%d write_max_latency=%s queries=%d query_errors=%d",
			timeout, st.viaAdapter2, st.written, st.inDB, st.writeErrs, ms(st.maxLat), st.queries, st.queryErrs)
	}
}

// assertComplete 校验数据完整：成功写入的行全部可查；失败的批次可能已生效（结果不确定），
// 但因重试写入同样的主键而被覆盖，多出的行数不超过失败批次的行数。
func assertComplete(t *testing.T, st failoverStats) {
	t.Helper()
	assert.GreaterOrEqual(t, st.inDB, st.written, "成功写入的行全部可查")
	assert.LessOrEqual(t, st.inDB-st.written, st.writeErrs*100, "多出的行只可能来自结果不确定的失败批次")
}

// Test9Cluster 验证 8 的集群部分：3 个 dnode（各自带 taosAdapter）、3 个 mnode、REPLICA 3，
// 写入过程中停止客户端当前连接的节点（taosd + taosAdapter 同时下线）。需要设置 IOT_SPIKE_CLUSTER=1。
func Test9Cluster(t *testing.T) {
	if os.Getenv("IOT_SPIKE_CLUSTER") != "1" {
		t.Skip("设置 IOT_SPIKE_CLUSTER=1 运行三节点集群验证")
	}
	ctx := context.Background()
	nw, err := network.New(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = nw.Remove(context.Background()) })
	cluster := map[string]string{"TAOS_FIRST_EP": "tda:6030"}
	nodes := map[string]*testutil.TDengine{}
	for _, name := range []string{"tda", "tdb", "tdc"} {
		td, err := testutil.StartTDengine(ctx, testutil.WithTDengineNetwork(nw, name), testutil.WithTDengineEnv(cluster))
		require.NoError(t, err, name)
		t.Cleanup(func() { _ = td.Terminate(context.Background()) })
		nodes[name] = td
	}
	admin := newClient(t, 1, nodes["tda"].Endpoint)
	scalar := func(q string) int64 {
		var n int64
		if err := admin.DB().QueryRowContext(ctx, q).Scan(&n); err != nil {
			return -1
		}
		return n
	}
	require.Eventually(t, func() bool {
		return scalar("SELECT COUNT(*) FROM information_schema.ins_dnodes WHERE status = 'ready'") == 3
	}, 2*time.Minute, time.Second)
	for _, id := range []int{2, 3} {
		exec(t, admin, fmt.Sprintf("CREATE MNODE ON DNODE %d", id))
	}
	require.Eventually(t, func() bool {
		return scalar("SELECT COUNT(*) FROM information_schema.ins_mnodes WHERE status = 'ready'") == 3
	}, 2*time.Minute, time.Second)

	c := newClient(t, 2, nodes["tdb"].Endpoint, nodes["tdc"].Endpoint, nodes["tda"].Endpoint)
	db := newDB(t, c, tdx.DatabaseOptions{Replica: 3, VGroups: 2})
	_, err = c.EnsureSuperTable(t.Context(), propStable(db))
	require.NoError(t, err)
	stopTimeout := 10 * time.Second
	st := failoverRun(t, c, db, 5*time.Second, 20*time.Second, func() {
		require.NoError(t, nodes["tdb"].Container.Stop(context.Background(), &stopTimeout))
	}, func() int { return connectionsFrom(t, c, nodes["tdb"]) }, 10*time.Second)
	assertComplete(t, st)
	report(t, "8-cluster", "dnodes=3 mnodes=3 replica=3 fault=stop_dnode_with_its_adapter conns_via_node_before=%d "+
		"rows_ok=%d rows_in_db=%d write_errors=%d write_max_latency=%s queries=%d query_errors=%d",
		st.viaAdapter2, st.written, st.inDB, st.writeErrs, ms(st.maxLat), st.queries, st.queryErrs)
}

// docker 执行 docker 命令（testcontainers 未提供 pause / unpause）。
func docker(t *testing.T, args ...string) {
	t.Helper()
	out, err := osexec.CommandContext(t.Context(), "docker", args...).CombinedOutput()
	require.NoError(t, err, string(out))
}

// waitFor 让验证负载运行一段墙上时间（技术验证的度量本身依赖真实时间，不属于单元测试的 sleep 约束）。
func waitFor(d time.Duration) {
	<-time.After(d)
}
