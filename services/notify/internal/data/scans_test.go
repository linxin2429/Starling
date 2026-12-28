package data

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestScanIsolation(t *testing.T) {
	clk := clock.NewFake(time.Unix(0, 0))
	app, platform := new(db.DB), new(db.DB)
	for _, tc := range []struct {
		name        string
		app, reader *db.DB
		instance    string
	}{
		{"无应用池", nil, platform, "api"},
		{"复用平台池", app, app, "api"},
		{"无实例名", app, platform, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(tc.app, tc.reader, nil, clk, idgen.V7{}, tc.instance)
			require.Error(t, err)
		})
	}
	t.Run("修复命令无平台权限", func(t *testing.T) {
		s, err := New(app, nil, nil, clk, idgen.V7{}, "repair")
		require.NoError(t, err)
		rows, err := s.Claim(t.Context(), 16)
		require.Empty(t, rows)
		require.ErrorIs(t, err, db.ErrPlatformNotAllowed)
		require.ErrorIs(t, s.Reconcile(t.Context()), db.ErrPlatformNotAllowed)
		require.NoError(t, s.CloseScans(t.Context()))
	})
}
