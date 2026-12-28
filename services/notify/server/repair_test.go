package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/service"
)

func repairSHA(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

type signedOrder struct {
	service.RepairFiles
	inspect, approve ed25519.PrivateKey
	ticket           map[string]any
	trust            []map[string]any
}

func newSigned(t *testing.T, in *eventv1.NotificationRequested, incident, candidate string, at time.Time) *signedOrder {
	t.Helper()
	inspector, approver := idgen.NewString(), idgen.NewString()
	ik, is, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	ak, as, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(in)
	require.NoError(t, err)
	evidence := []byte("case evidence")
	s := &signedOrder{
		RepairFiles: service.RepairFiles{Intent: b, Isolation: evidence},
		inspect:     is, approve: as,
		trust: []map[string]any{
			{"tenant_id": in.GetTenantId(), "user_id": inspector, "role": "inspector", "public_key": []byte(ik)},
			{"tenant_id": in.GetTenantId(), "user_id": approver, "role": "approver", "public_key": []byte(ak)},
		},
		ticket: map[string]any{
			"tenant_id": in.GetTenantId(), "mid": in.GetMid(), "issue_id": incident, "candidate_digest": candidate,
			"request_id": uuid.NewString(), "inspector_id": inspector, "approver_id": approver,
			"source":    strings.TrimPrefix(in.GetSource().String(), "NOTIFICATION_SOURCE_"),
			"operation": "notify.repair-intake.v1", "approved_at": at, "expires_at": at.Add(5 * time.Minute),
			"wire_sha256": repairSHA(b), "isolation_sha256": repairSHA(evidence), "credentials_isolated": true,
			"original_internal_allowed": true, "quarantined_at": at,
		},
	}
	s.sign(t)
	return s
}

func (s *signedOrder) sign(t *testing.T) {
	t.Helper()
	var err error
	s.Approval, err = json.Marshal(s.ticket)
	require.NoError(t, err)
	s.Trust, err = json.Marshal(s.trust)
	require.NoError(t, err)
	s.InspectorSignature = ed25519.Sign(s.inspect, s.Approval)
	s.ApproverSignature = ed25519.Sign(s.approve, s.Approval)
}

func repairExample(t *testing.T) *signedOrder {
	t.Helper()
	at := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	mid := idgen.NewString()
	return newSigned(t, &eventv1.NotificationRequested{
		TenantId: idgen.NewString(), Mid: mid, ActionId: mid, NotificationId: idgen.NewString(),
		Source: eventv1.NotificationSource_NOTIFICATION_SOURCE_RULE, BusinessKey: "test",
		RouteId: idgen.NewString(), RouteRevision: 1, RootMid: idgen.NewString(), CausationMid: idgen.NewString(),
		OccurredAt: timestamppb.New(at), ExpiresAt: timestamppb.New(at.Add(time.Hour)), Hop: 1,
	}, idgen.NewString(), repairSHA([]byte("candidate")), at)
}

func TestRepairSignedManifest(t *testing.T) {
	s := repairExample(t)
	o, err := s.Parse()
	require.NoError(t, err)
	require.Equal(t, o.Intent.MID, o.Intent.ActionID)
	require.Equal(t, s.ticket["mid"], o.Intent.MID.String())
	for _, mutate := range []func(*signedOrder){
		func(s *signedOrder) { s.InspectorSignature = s.ApproverSignature },
		func(s *signedOrder) { s.Isolation = nil },
		func(s *signedOrder) { s.Intent[0]++ },
		func(s *signedOrder) { s.Approval = append(s.Approval, '\n') },
		func(s *signedOrder) { s.Approval = bytes.Replace(s.Approval, []byte("{"), []byte(`{"mid":null,`), 1) },
		func(s *signedOrder) { s.Trust = nil },
	} {
		s = repairExample(t)
		mutate(s)
		_, err := s.Parse()
		require.ErrorIs(t, err, biz.ErrDenied)
	}
	for _, mutate := range []func(*signedOrder){
		func(s *signedOrder) { s.trust[0]["tenant_id"] = idgen.NewString() },
		func(s *signedOrder) { s.trust[0]["user_id"] = s.trust[1]["user_id"] },
		func(s *signedOrder) { s.trust[0]["public_key"] = s.trust[1]["public_key"] },
		func(s *signedOrder) { s.trust[0]["role"] = "approver" },
		func(s *signedOrder) { s.ticket["candidate_digest"] = "bad" },
		func(s *signedOrder) { s.ticket["isolation_sha256"] = s.ticket["wire_sha256"] },
		func(s *signedOrder) { s.ticket["credentials_isolated"] = false },
		func(s *signedOrder) { s.ticket["source"] = "ALARM" },
		func(s *signedOrder) { s.ticket["mid"] = idgen.NewString() },
		func(s *signedOrder) { s.ticket["ignored"] = true },
		func(s *signedOrder) {
			s.Intent = append(s.Intent, s.Intent...)
			s.ticket["wire_sha256"] = repairSHA(s.Intent)
		},
	} {
		s = repairExample(t)
		mutate(s)
		s.sign(t)
		_, err := s.Parse()
		require.ErrorIs(t, err, biz.ErrDenied)
	}
}

func (s *signedOrder) files(t *testing.T) (string, []string) {
	t.Helper()
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, data, 0o400))
		return p
	}
	return write("trust", s.Trust), []string{
		"--approval", write("ticket", s.Approval),
		"--approver-signature", write("approver", s.ApproverSignature),
		"--inspector-signature", write("inspector", s.InspectorSignature),
		"--intent", write("request", s.Intent), "--isolation-evidence", write("evidence", s.Isolation),
	}
}

func runRepairCLI(t *testing.T, trust string, args []string, runner repairRunner) (string, error) {
	t.Helper()
	var out bytes.Buffer
	cmd := cli.NewRootCommand(cli.Spec{
		Name: "notify", Out: &out, Commands: []*cobra.Command{repairCommand(trust, runner)},
	})
	cmd.SetArgs(append([]string{"repair-intake"}, args...))
	err := cmd.ExecuteContext(t.Context())
	return out.String(), err
}

func TestRepairCommand(t *testing.T) {
	s := repairExample(t)
	trust, args := s.files(t)
	runner := func(ctx context.Context, config string, o *biz.RepairOrder, apply bool) (biz.RepairResult, error) {
		_, ok := ctx.Deadline()
		require.True(t, ok)
		require.Equal(t, "/etc/iot/notify.yaml", config)
		require.Equal(t, s.ticket["mid"], o.Intent.MID.String())
		if apply {
			return biz.RepairApplied, nil
		}
		return biz.RepairChecked, nil
	}
	out, err := runRepairCLI(t, trust, args, runner)
	require.NoError(t, err)
	require.Contains(t, out, "checked request_id=")
	out, err = runRepairCLI(t, trust, append(args, "--apply"), runner)
	require.NoError(t, err)
	require.Contains(t, out, "applied request_id=")
	require.Equal(t, "repair-intake", RepairCommand().Use)
	_, err = runRepairCLI(t, trust, args[:len(args)-2], runner)
	require.Error(t, err)
	_, err = runRepairCLI(t, trust, append(args, "--trust", trust), runner)
	require.Error(t, err)
	require.NoError(t, os.Chmod(trust, 0o600))
	_, err = runRepairCLI(t, trust, args, runner)
	require.Error(t, err)
	s.Approval = append(s.Approval, ' ')
	trust, args = s.files(t)
	_, err = runRepairCLI(t, trust, args, runner)
	require.ErrorContains(t, err, "签名")
	s.sign(t)
	trust, args = s.files(t)
	for _, failure := range []error{biz.ErrDenied, biz.ErrNotFound, biz.ErrUnavailable} {
		fail := func(context.Context, string, *biz.RepairOrder, bool) (biz.RepairResult, error) {
			return "", failure
		}
		_, err = runRepairCLI(t, trust, args, fail)
		require.Error(t, err)
	}
}
