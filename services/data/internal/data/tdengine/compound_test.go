package tdengine

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func TestCompoundWriteResult(t *testing.T) {
	t.Parallel()
	at := time.Unix(1800000000, 0).UTC()
	c := &batchClient{}
	w := Writer{Client: c, Clock: clock.NewFake(at)}
	tenant, rule := idgen.New(), idgen.New()
	row := func() ingest.Row {
		return ingest.Row{
			At: at, RuleID: rule, Device: ingest.Device{TenantID: tenant},
			Values: map[string]any{"mid": idgen.Compact(idgen.New()), "revision": int64(2)},
		}
	}
	b := ingest.Batch{
		Target: schema.Target{Database: schema.OpsDatabase, Stable: schema.RuleExec},
		Rows:   []ingest.Row{row(), row()}, Columns: []string{"ts", "mid", "revision"},
	}
	c.result = tdx.WriteResult{Rows: 2, Affected: 2}
	_, err := w.Write(t.Context(), b)
	require.NoError(t, err)
	require.Equal(t, []string{"tenant_id", "rule_id"}, c.batch.TagNames)
	require.Len(t, c.batch.Tables, 1)
	name := c.batch.Tables[0].Name
	require.Len(t, c.batch.Tables[0].Rows, 2)
	require.Equal(t, []string{idgen.Compact(tenant), idgen.Compact(rule)}, c.batch.Tables[0].Tags)
	c.result.Affected = 1
	_, err = w.Write(t.Context(), b)
	require.ErrorIs(t, err, ingest.ErrUnavailable)
	c.result.Invalid = []tdx.InvalidRow{{Table: name, Row: 1, Err: tdx.ErrValueTooLong}}
	_, err = w.Write(t.Context(), b)
	require.ErrorIs(t, err, ingest.ErrUnavailable)
	c.result.Rows = 1
	failed, err := w.Write(t.Context(), b)
	require.NoError(t, err)
	require.ErrorIs(t, failed[1], ingest.ErrMismatch)
	c.result = tdx.WriteResult{Expired: 1, Rows: 1, Affected: 1}
	_, err = w.Write(t.Context(), b)
	require.ErrorIs(t, err, ingest.ErrUnavailable)
}
