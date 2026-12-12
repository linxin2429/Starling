package data

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/db/dbtest"
	"github.com/linxin2429/Starling/pkg/dekstore"
)

func TestNewDEKStore(t *testing.T) {
	t.Parallel()
	pool, err := db.FromSQLDB(dbtest.New().Open(), db.Config{})
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	s, err := NewDEKStore(pool, clock.NewFake(testStart), &seqIDs{})
	require.NoError(t, err)
	_, err = s.ListStale(context.Background(), 1, 10)
	require.ErrorIs(t, err, dekstore.ErrNoPlatformPool, "P1 不提供 DEK 重新包装，不传平台连接池")
	_, err = NewDEKStore(nil, clock.NewFake(testStart), &seqIDs{})
	require.Error(t, err)
}
