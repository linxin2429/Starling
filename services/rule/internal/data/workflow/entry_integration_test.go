//go:build integration

package workflow

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func (*testCatalog) CompleteInput(context.Context, wf.RunRequest, string) error { return nil }

type entryRecorder struct {
	*testCatalog
	store     *Store
	refuse    error
	execution string
}

func (r *entryRecorder) CompleteInput(ctx context.Context, in wf.RunRequest, id string) error {
	tx, ok := r.store.DB.Tx(ctx)
	if !ok {
		return corrupt()
	}
	var count int
	if err := tx.Raw("SELECT count(1) FROM rule_execution WHERE tenant_id=? AND id=?", in.TenantID, id).Scan(&count).Error; err != nil {
		return err
	}
	if count != 1 {
		return corrupt()
	}
	r.execution = id
	return r.refuse
}

func TestEntryAssociation(t *testing.T) {
	store, clk := integrationStore(t)
	x := newRig(t, store, clk)
	x.compile(t, definition(re.Node{ID: "end", Version: 1, Stop: &re.Stop{}}))
	ctx := t.Context()
	c := &entryRecorder{testCatalog: x.cat, store: store, refuse: errors.New("引用冲突")}
	e := wf.New(wf.Dependencies{Internal: func(string) bool { return true }, Store: store, Clock: clk, Catalog: c})
	in := x.request()
	_, err := e.Run(ctx, in)
	require.ErrorIs(t, err, c.refuse)
	require.NotEmpty(t, c.execution)
	require.NoError(t, store.transaction(ctx, x.tenant, func(_ context.Context, tx *gorm.DB) error {
		var count int
		err := tx.Raw("SELECT count(1) FROM rule_execution WHERE tenant_id=?", x.tenant).Scan(&count).Error
		require.Zero(t, count)
		return err
	}))
	c.refuse, c.execution = nil, ""
	first, err := e.Run(ctx, in)
	require.NoError(t, err)
	require.Equal(t, first.ID, c.execution)
	second, err := e.Run(ctx, in)
	require.NoError(t, err)
	require.Equal(t, first.ID, second.ID)
}
