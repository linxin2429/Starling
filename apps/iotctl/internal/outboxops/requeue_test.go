package outboxops

import (
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/db/dbtest"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// 独立验证只读属性与发给数据库的集合，防止预览写入、跨行扩大选择范围或提交时隐式重试。
func TestTransaction(t *testing.T) {
	t.Parallel()
	tenant, first, second := idgen.NewString(), idgen.New(), idgen.New()
	for _, tc := range []struct {
		name                string
		execute, all, empty bool
	}{
		{"只读预览", false, false, false},
		{"按 ID 执行", true, false, false},
		{"平台范围全选", true, true, false},
		{"空选择绝不触发全量", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := dbtest.New()
			fake.On("^SELECT EXISTS").Return([]string{"allowed"}, []driver.Value{true})
			if !tc.empty {
				fake.On(`^SELECT .*mq_outbox`).Return([]string{"id", "attempts", "dead_at"}, []driver.Value{first.String(), int64(7), time.Unix(42, 0)})
			}
			fake.On("^UPDATE mq_outbox").Affect(1)
			conn, err := db.FromSQLDB(fake.Open(), db.DefaultConfig("test"))
			require.NoError(t, err)
			t.Cleanup(conn.Close)
			r := Request{Service: "device", Execute: tc.execute, Operator: "ops", All: tc.all, Platform: tc.all}
			if !tc.all {
				r.TenantID, r.IDs = tenant, []string{first.String(), second.String()}
			}
			ids, err := r.validate()
			require.NoError(t, err)
			rows, err := r.runTx(t.Context(), conn, ids)
			require.NoError(t, err)
			if tc.empty {
				assert.Empty(t, rows)
			} else {
				require.Len(t, rows, 1)
				assert.Equal(t, first, rows[0].ID)
			}
			txs := fake.Txs()
			require.Len(t, txs, 1)
			assert.Equal(t, !tc.execute, txs[0].ReadOnly)
			assert.True(t, txs[0].Committed)
			var selected, updated bool
			for _, call := range fake.Calls() {
				assert.Equal(t, 1, call.Tx)
				switch {
				case strings.HasPrefix(call.SQL, "SELECT") && strings.Contains(call.SQL, "FROM \"public\".\"mq_outbox\""):
					selected = true
					assert.NotContains(t, call.SQL, "payload")
					assert.NotContains(t, call.SQL, "headers")
					assert.NotContains(t, call.SQL, "last_error")
					assert.Equal(t, tc.execute, strings.Contains(call.SQL, "FOR UPDATE"))
					assert.Equal(t, tc.all, strings.Contains(call.SQL, "tenant_id IS NULL"))
					if !tc.all {
						assert.Contains(t, call.Args, tenant)
						assert.Contains(t, call.Args, db.Array([]uuid.UUID{first, second}))
					}
				case strings.HasPrefix(call.SQL, "UPDATE mq_outbox"):
					updated = true
					assert.Equal(t, []any{db.Array([]uuid.UUID{first}), db.Array([]uuid.UUID{first})}, call.Args)
				}
			}
			assert.True(t, selected)
			assert.Equal(t, tc.execute && !tc.empty, updated)
		})
	}
}

func TestTransactionFailure(t *testing.T) {
	t.Parallel()
	r := Request{Service: "device", Execute: true, Operator: "ops", All: true, Platform: true}
	for _, stage := range []string{"SET LOCAL", "SELECT EXISTS", "SELECT .*mq_outbox", "COMMIT"} {
		fake := dbtest.New()
		if stage == "COMMIT" {
			fake.FailCommit(&pgconn.PgError{Code: "40001"})
		} else {
			fake.On("^" + stage).Fail(errors.New("driver-error"))
		}
		fake.On("^SELECT EXISTS").Return([]string{"allowed"}, []driver.Value{true})
		conn, err := db.FromSQLDB(fake.Open(), db.DefaultConfig("test"))
		require.NoError(t, err)
		t.Cleanup(conn.Close)
		records, err := r.runTx(t.Context(), conn, nil)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "driver-error")
		assert.Empty(t, records)
		require.Len(t, fake.Txs(), 1)
		assert.Equal(t, stage != "COMMIT", fake.Txs()[0].RolledBack)
	}
}
