package coverage

import (
	"crypto/ed25519"
	"encoding/json/v2"
	"maps"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestEndorseRecovery(t *testing.T) {
	now := time.Date(2026, time.December, 26, 10, 0, 0, 0, time.UTC)
	req := RecoveryRequest{
		ID: idgen.New(), Epoch: idgen.New(), State: make([]byte, 32), Action: Seal, SourceFrom: now.Add(-time.Hour),
		Timeline: "00000001", WAL: "0/1020", IssuedAt: now, ExpiresAt: now.Add(15 * time.Minute),
	}
	raw, err := json.Marshal(req)
	require.NoError(t, err)
	keys := map[uuid.UUID]ed25519.PublicKey{}
	var approvals [2]Approval
	for i := range approvals {
		pub, priv, err := ed25519.GenerateKey(nil)
		require.NoError(t, err)
		id := idgen.New()
		keys[id] = pub
		approvals[i] = Approval{Operator: id, Signature: ed25519.Sign(priv, raw)}
	}
	votes, err := json.Marshal(approvals)
	require.NoError(t, err)
	e, err := Endorse(raw, votes, keys, now)
	require.NoError(t, err)
	require.Equal(t, req, e.Request)
	duplicate := maps.Clone(keys)
	duplicate[approvals[0].Operator] = keys[approvals[1].Operator]
	repeated, err := json.Marshal([2]Approval{approvals[0], approvals[0]})
	require.NoError(t, err)
	req.Epoch = idgen.New()
	modified, err := json.Marshal(req)
	require.NoError(t, err)
	for _, tc := range []struct {
		name       string
		raw, votes []byte
		keys       map[uuid.UUID]ed25519.PublicKey
		at         time.Time
	}{
		{"same signer", raw, repeated, keys, now},
		{"same public key", raw, votes, duplicate, now},
		{"unknown signers", raw, votes, nil, now},
		{"expired", raw, votes, keys, req.ExpiresAt},
		{"future", raw, votes, keys, now.Add(-time.Nanosecond)},
		{"different epoch", modified, votes, keys, now},
		{"noncanonical", append(raw, '\n'), votes, keys, now},
		{"missing signature", raw, []byte("[]"), keys, now},
		{"invalid json", []byte("{}"), votes, keys, now},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Endorse(tc.raw, tc.votes, tc.keys, tc.at)
			require.ErrorIs(t, err, errApproval)
		})
	}
}

func TestEndorseRecoveryScope(t *testing.T) {
	now := time.Date(2026, time.December, 26, 10, 0, 0, 0, time.UTC)
	good := RecoveryRequest{
		ID: idgen.New(), Epoch: idgen.New(), State: make([]byte, 32), Action: Seal, SourceFrom: now.Add(-time.Hour),
		Timeline: "00000001", WAL: "0/1020", IssuedAt: now, ExpiresAt: now.Add(15 * time.Minute),
	}
	require.NoError(t, good.Validate(now))
	for _, tc := range []struct {
		name   string
		modify func(*RecoveryRequest)
	}{
		{"unknown", func(r *RecoveryRequest) { r.Action = "reset" }},
		{"seal with bus", func(r *RecoveryRequest) { r.Bus = make([]byte, 32) }},
		{"no topology", func(r *RecoveryRequest) { r.Action = Timeline }},
		{"no model", func(r *RecoveryRequest) { r.Action = RecoverModel }},
		{"missing target", func(r *RecoveryRequest) { r.Action = Activate }},
		{"unbound model", func(r *RecoveryRequest) { r.Model = &ModelWitness{} }},
		{"unbound replay", func(r *RecoveryRequest) { r.Action, r.Witness = Repair, &ReplayWitness{} }},
		{"unbounded expiry", func(r *RecoveryRequest) { r.ExpiresAt = r.ExpiresAt.Add(time.Nanosecond) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := good
			tc.modify(&r)
			require.ErrorIs(t, r.Validate(now), errApproval)
		})
	}
}
