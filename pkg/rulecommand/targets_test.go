package rulecommand

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func fixture() (Targets, Selection) {
	req := sample()
	low := Target{
		TenantID: req.GetTenantId(), ProductID: req.GetGrant().GetProductId(), ModelVersion: 4, ScriptVersion: 5,
		Kind: "set", Identifier: "speed", Risk: "normal", EvidenceSHA256: strings.Repeat("a", 64),
	}
	high := low
	high.Identifier, high.Risk, high.DedupKey = "mode", "dangerous", "device_message_id"
	high.RetryHorizon, high.DedupRetention = 10*time.Minute, 20*time.Minute
	return Targets{Revision: 6, Entries: []Target{high, low}}, Selection{
		TenantID: low.TenantID, ProductID: low.ProductID, ModelVersion: 4, ScriptVersion: 5, Kind: "set", Identifiers: []string{"speed", "mode"},
	}
}

func TestTargets(t *testing.T) {
	ts, sel := fixture()
	c, err := ts.Compile()
	require.NoError(t, err)
	a, err := c.Check(sel)
	require.NoError(t, err)
	require.True(t, a.Dangerous)
	require.True(t, a.MayRepeat)
	require.True(t, a.VerifyKey)
	sel.Identifiers = []string{"mode", "speed"}
	ts.Entries[0], ts.Entries[1] = ts.Entries[1], ts.Entries[0]
	h, err := ts.Approve(sel)
	require.NoError(t, err)
	require.Equal(t, a.Digest, h)
	ts.Revision++
	h, err = ts.Approve(sel)
	require.NoError(t, err)
	require.NotEqual(t, a.Digest, h)
	ts.Revision--
	ts.Entries[0].EvidenceSHA256 = strings.Repeat("c", 64)
	h, err = ts.Approve(sel)
	require.NoError(t, err)
	require.NotEqual(t, a.Digest, h)
	sel.Identifiers = []string{"speed", "speed"}
	_, err = c.Check(sel)
	require.Error(t, err)
	sel.Identifiers = nil
	_, err = c.Check(sel)
	require.Error(t, err)
	sel.Identifiers = []string{"speed"}
	sel.ModelVersion++
	_, err = c.Check(sel)
	require.Error(t, err)
	sel.ModelVersion--
	a, err = c.Check(sel)
	require.NoError(t, err)
	require.False(t, a.Dangerous)
	require.True(t, a.MayRepeat)
	require.NoError(t, Targets{}.Validate())
	_, err = Targets{}.Approve(sel)
	require.Error(t, err)
}

func TestInvalidCatalog(t *testing.T) {
	for name, change := range map[string]func(*Targets){
		"revision":          func(ts *Targets) { ts.Revision = 0 },
		"duplicate":         func(ts *Targets) { ts.Entries[1] = ts.Entries[0] },
		"tenant":            func(ts *Targets) { ts.Entries[0].TenantID = "*" },
		"kind":              func(ts *Targets) { ts.Entries[0].Kind = "unknown" },
		"identifier":        func(ts *Targets) { ts.Entries[0].Identifier = "*" },
		"model":             func(ts *Targets) { ts.Entries[0].ModelVersion = 0 },
		"risk":              func(ts *Targets) { ts.Entries[0].Risk = "unknown" },
		"evidence":          func(ts *Targets) { ts.Entries[0].EvidenceSHA256 = "not-a-digest" },
		"unknown lifetime":  func(ts *Targets) { ts.Entries[0].RetryHorizon = 0 },
		"understated retry": func(ts *Targets) { ts.Entries[0].RetryHorizon = RetryWindow - time.Second },
		"short retention":   func(ts *Targets) { ts.Entries[0].DedupRetention = time.Second },
		"no key":            func(ts *Targets) { ts.Entries[0].DedupKey = "" },
		"wrong key":         func(ts *Targets) { ts.Entries[0].DedupKey = "action_id" },
	} {
		t.Run(name, func(t *testing.T) {
			ts, sel := fixture()
			change(&ts)
			_, err := ts.Approve(sel)
			require.Error(t, err)
		})
	}
}

func TestCustomTarget(t *testing.T) {
	ts, sel := fixture()
	e := &ts.Entries[0]
	e.Kind, e.DedupKey, e.Identifier = "message", "action_id", "alerts/mode"
	sel.Kind, sel.Identifiers = e.Kind, []string{e.Identifier}
	_, err := ts.Approve(sel)
	require.NoError(t, err)
	e.Identifier = "alerts/#"
	require.Error(t, ts.Validate())
}

func TestBusinessKey(t *testing.T) {
	for _, tc := range []struct {
		body       string
		custom, ok bool
	}{
		{`{"id":"123"}`, false, true},
		{`{"id":123}`, false, true},
		{`{"id":123.0}`, false, false},
		{`{"action_id":"123"}`, true, true},
		{`{"action_id":123}`, true, false},
		{`{"action_id":"123","action_id":"123"}`, true, false},
		{`{"id":"123"}`, true, false},
		{`{"ACTION_ID":"123"}`, true, false},
		{`{"a":{"action_id":"123"}}`, true, false},
		{`null`, false, false},
		{`[]`, false, false},
	} {
		require.Equal(t, tc.ok, HasBusinessKey([]byte(tc.body), tc.custom, "123"), tc.body)
	}
}

func FuzzBusinessKey(f *testing.F) {
	f.Add([]byte(`{"action_id":"123"}`), true, "123")
	f.Add([]byte(`{"id":123}`), false, "123")
	f.Add([]byte(`{"id":"123","id":124}`), false, "123")
	f.Fuzz(func(t *testing.T, payload []byte, custom bool, expected string) {
		if HasBusinessKey(payload, custom, expected) {
			require.NotEmpty(t, expected)
			require.True(t, HasBusinessKey(append([]byte(" "), payload...), custom, expected))
			require.False(t, HasBusinessKey(payload, custom, expected+"x"))
		}
	})
}
