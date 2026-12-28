package server

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestArchiveRecoveryValidation(t *testing.T) {
	start := archiveOptions{revision: 1, request: uuid.NewString()}
	finish := archiveOptions{revision: 2, request: uuid.NewString(), verified: true, from: "2026-12-27T00:00:00.001Z"}
	for _, tc := range []struct {
		op   string
		opts archiveOptions
		pass bool
	}{
		{"status", archiveOptions{}, true},
		{"status", start, false},
		{"begin", start, true},
		{"finish", finish, true},
		{"begin", finish, false},
		{"finish", start, false},
		{"uncertain", start, false},
		{"begin", archiveOptions{request: idgen.NewString(), revision: 1}, false},
		{"begin", archiveOptions{request: uuid.NewString()}, false},
		{"finish", archiveOptions{request: uuid.NewString(), revision: 2, verified: true, from: "2026-12-27T00:00:00.0001Z"}, false},
		{"finish", archiveOptions{request: uuid.NewString(), revision: 2, verified: true, from: "2026-12-27T00:00:00+08:00"}, false},
	} {
		change, err := tc.opts.parse(tc.op)
		if !tc.pass {
			require.Error(t, err)
			continue
		}
		require.NoError(t, err)
		if tc.op == "status" {
			require.Nil(t, change)
			continue
		}
		require.Equal(t, tc.op == "begin", change.Begin)
		require.Equal(t, tc.opts.revision, change.ExpectedRevision)
		require.Equal(t, tc.opts.request, change.RequestID.String())
	}
}
