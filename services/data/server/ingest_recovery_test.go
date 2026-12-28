package server

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

func TestIngestRecoveryInputs(t *testing.T) {
	epoch, tenant, product := idgen.New(), idgen.New(), idgen.New()
	base := ingestRecoveryOptions{epoch: epoch.String(), action: coverage.Seal}
	w := ingestRecoveryOptions{
		epoch: epoch.String(), action: coverage.Repair, tenant: tenant.String(), stream: "EVENTS_0", sequence: 1,
	}
	m := ingestRecoveryOptions{
		epoch: epoch.String(), action: coverage.RecoverModel, tenant: tenant.String(), product: product.String(), path: "temp",
	}
	in, err := w.read("inspect", nil, time.Time{})
	require.NoError(t, err)
	require.Equal(t, epoch, in.epoch)
	require.Equal(t, &coverage.ReplayWitness{TenantID: tenant, Stream: w.stream, Original: 1}, in.key)
	in, err = m.read("inspect", nil, time.Time{})
	require.NoError(t, err)
	require.Equal(t, &coverage.ModelWitness{TenantID: tenant, ProductID: product, Path: m.path}, in.model)
	for _, tc := range []struct {
		name string
		mode string
		in   ingestRecoveryOptions
		edit func(*ingestRecoveryOptions)
	}{
		{"invalid mode", "approve", base, func(*ingestRecoveryOptions) {}},
		{"missing action", "inspect", base, func(o *ingestRecoveryOptions) { o.action = "" }},
		{"missing epoch", "inspect", base, func(o *ingestRecoveryOptions) { o.epoch = "" }},
		{"seal with key", "inspect", base, func(o *ingestRecoveryOptions) { o.tenant = tenant.String() }},
		{"unbound path", "inspect", w, func(o *ingestRecoveryOptions) { o.path = "temp" }},
		{"repair without original", "inspect", w, func(o *ingestRecoveryOptions) { o.sequence = 0 }},
		{"model with position", "inspect", m, func(o *ingestRecoveryOptions) { o.sequence = 1 }},
		{"model without product", "inspect", m, func(o *ingestRecoveryOptions) { o.product = "" }},
		{"signed input override", "apply", base, func(o *ingestRecoveryOptions) { o.manifest = "ignored" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.edit(&tc.in)
			_, err := tc.in.read(tc.mode, nil, time.Time{})
			require.ErrorIs(t, err, coverage.ErrEvidence)
		})
	}
}

func TestIngestRecoveryFiles(t *testing.T) {
	dir := t.TempDir()
	o := ingestRecoveryOptions{manifest: filepath.Join(dir, "manifest"), approvals: filepath.Join(dir, "signatures")}
	_, err := o.read("apply", nil, time.Time{})
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoError(t, os.WriteFile(o.manifest, []byte("{}"), 0o600))
	_, err = o.read("apply", nil, time.Time{})
	require.ErrorIs(t, err, os.ErrNotExist)
	for _, n := range []int{0, 16385} {
		require.NoError(t, os.WriteFile(o.approvals, make([]byte, n), 0o600))
		_, err = o.read("apply", nil, time.Time{})
		require.ErrorIs(t, err, coverage.ErrEvidence)
	}
	require.NoError(t, os.WriteFile(o.approvals, []byte("[]"), 0o600))
	_, err = o.read("apply", nil, time.Time{})
	require.Error(t, err)
}

func TestIngestRecoveryOffline(t *testing.T) {
	cmd := IngestRecoveryCommand()
	cmd.SetArgs([]string{"inspect"})
	cmd.SilenceUsage, cmd.SilenceErrors = true, true
	require.ErrorContains(t, cmd.ExecuteContext(t.Context()), "config")
	cmd.Flags().String("config", filepath.Join(t.TempDir(), "absent.yaml"), "")
	require.Error(t, cmd.ExecuteContext(t.Context()))
	_, err := connectRecovery(t.Context(), &conf.Recovery{}, clock.Real())
	require.Error(t, err)
}
