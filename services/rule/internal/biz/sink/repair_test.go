package sink

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestProofIsIndependentAndBound(t *testing.T) {
	dt := time.Date(2026, time.December, 30, 12, 0, 0, 0, time.UTC)
	digest := func(s string) string { b := sha256.Sum256([]byte(s)); return hex.EncodeToString(b[:]) }
	route := Route{Group: "north", Revision: 3, PolicyRevision: 2}
	a := Repair{
		ApprovalID: idgen.NewString(), Inspector: idgen.NewString(), Approver: idgen.NewString(),
		Tenant: idgen.NewString(), ActionID: idgen.NewString(), Stream: "SINK_north", StreamCreatedNS: 11,
		PublishSeq: 9, RouteRevision: 3, PolicyRevision: 2, WireDigest: digest("wire"),
		MissingDigest: digest("missing"), DLQDigest: digest("dlq"), PGDigest: digest("pg"),
		CheckedAtMS: dt.UnixMilli(), ApprovedAtMS: dt.Add(time.Minute).UnixMilli(),
		ExpiresAtMS: dt.Add(15 * time.Minute).UnixMilli(),
	}
	require.True(t, a.Valid(route))
	require.False(t, a.Current(dt))
	require.True(t, a.Current(dt.Add(time.Minute)))
	require.False(t, a.Current(dt.Add(15*time.Minute)))
	for _, alter := range []func(*Repair){
		func(r *Repair) { r.ExpiresAtMS++ },
		func(r *Repair) { r.Tenant = "" },
		func(r *Repair) { r.Inspector = r.Approver },
		func(r *Repair) { r.DLQDigest = r.PGDigest },
		func(r *Repair) { r.MissingDigest = "" },
		func(r *Repair) { r.ApprovalID = "broken" },
		func(r *Repair) { r.ActionID = "broken" },
		func(r *Repair) { r.StreamCreatedNS = 0 },
		func(r *Repair) { r.Stream = "SINK_south" },
		func(r *Repair) { r.RouteRevision++ },
		func(r *Repair) { r.PolicyRevision++ },
		func(r *Repair) { r.WireDigest = "abc" },
	} {
		bad := a
		alter(&bad)
		require.False(t, bad.Valid(route))
	}
}
