package ledger

import (
	"encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
)

func TestWindowsAndIDs(t *testing.T) {
	d := NewDevice("d", "t", "p", 2000, 121000, true)
	a := load.Message{Kind: load.Batch, Seq: 1, Timestamp: 59999, Properties: 3, Events: 2}
	b := load.Message{Kind: load.Property, Seq: 4, Timestamp: 100000, Properties: 1, Extra: true}
	c := load.Message{Kind: load.Property, Seq: 5, Timestamp: 120000, Properties: 1, Extra: true}
	d.Enqueued(a, "ABCDEFGHIJ-1")
	d.Enqueued(b, "ABCDEFGHIJ-z")
	d.Enqueued(c, "ABCDEFGHIJ-11_a")
	d.Enqueued(load.Message{}, "")
	d.Finish(a, Outcome{Attempts: 3, Committed: true, Code: 200})
	d.Finish(b, Outcome{Attempts: 1, Committed: true, Code: 460})
	d.Finish(c, Outcome{Attempts: 1})
	d.Finish(load.Message{Kind: load.Reply}, Outcome{})
	d.Replay(a)
	d.Exclude(a)
	d.Exclude(a)
	require.True(t, d.Valid())
	u := &d.Uplinks[0]
	require.Equal(t, int64(3), u.MaxAckedSeq)
	require.Equal(t, int64(5), u.MaxSentSeq)
	require.Equal(t, []uint16{1, 2, 0}, u.Acked)
	require.Equal(t, []uint16{2, 4, 0}, u.Resent)
	require.Equal(t, []uint16{1, 2, 0}, u.Replayed)
	require.Equal(t, []uint16{0, 1, 0}, u.Rejected)
	require.Equal(t, []uint16{0, 0, 1}, u.Unresolved)
	require.Equal(t, []uint16{0, 2, 0}, d.Uplinks[1].Acked)
	require.Equal(t, []uint16{0, 1, 0}, d.Uplinks[2].Rejected)
	require.Equal(t, []int{0, 1}, u.Excluded)
	for seq, want := range []string{"", "1", "1", "1", "z", "11", ""} {
		id, ok := u.MessageID(int64(seq))
		if want == "" {
			require.False(t, ok)
		} else {
			require.Equal(t, "ABCDEFGHIJ-"+want, id)
		}
	}
	bts, err := json.Marshal(u)
	require.NoError(t, err)
	require.Contains(t, string(bts), `"id_rows":[3,1,1]`)
	var decoder Uplink
	require.NoError(t, json.Unmarshal(bts, &decoder))
	require.Equal(t, u, &decoder)
	d.Enqueued(a, "invalid")
	require.False(t, d.Valid())
	d.Exclude(load.Message{Timestamp: 999999, Properties: 1})
	d.Finish(a, Outcome{Attempts: 70000})
}

func TestRawOrderAndAmbiguity(t *testing.T) {
	d := NewDevice("d", "t", "p", 0, 120001, false)
	var r RawBook
	add := func(id string) {
		r.Add(&Flight{Message: load.Message{Kind: load.Property, Properties: 1, Timestamp: 2}, Outcome: Outcome{ID: id}})
		r.Sent(id, 1)
	}
	commit := func(id string) *Flight { return r.Commit(Outcome{ID: id, Committed: true, AckedMS: 9}) }
	ack := func(id string, code int, ms int64) *Flight {
		p, match := r.Reply(id, code, ms, d)
		require.Equal(t, RawMatched, match)
		return p
	}
	require.Nil(t, commit("missing"))
	add("a")
	require.Nil(t, ack("a", 200, 2))
	require.Nil(t, ack("a", 200, 3))
	require.Equal(t, "ok", commit("a").Outcome.Result)
	add("b")
	require.Nil(t, commit("b"))
	require.Equal(t, "reply_error", ack("", 6802, 4).Outcome.Result)
	add("early")
	require.Nil(t, ack("", 6801, 4))
	early := commit("early")
	require.Equal(t, "reply_error", early.Outcome.Result)
	require.Equal(t, 6801, early.Outcome.Code)
	r.Sent("05", 5)
	p, match := r.Reply("", 6801, 6, d)
	require.Equal(t, RawSupplement, match)
	require.Nil(t, p)
	add("c")
	r.Sent("05", 7)
	_, match = r.Reply("", 6801, 60007, d)
	require.Equal(t, RawAmbiguous, match)
	require.Equal(t, []int{0}, d.Uplinks[0].Excluded)
	require.Nil(t, commit("c"))
	require.Equal(t, "reply_error", ack("", 6802, 60008).Outcome.Result)
	add("d")
	add("e")
	_, match = r.Reply("", 6802, 5, d)
	require.Equal(t, RawAmbiguous, match)
	require.Nil(t, commit("e"))
	require.Equal(t, "reply_timeout", r.Disconnect()[0].Outcome.Result)
	require.Equal(t, 1, r.Pending())
	_, match = r.Reply("", 6802, 5, d)
	require.Equal(t, RawAmbiguous, match)
	r.Sent("d", 6)
	require.Nil(t, commit("d"))
	require.Equal(t, "ok", ack("d", 200, 7).Outcome.Result)
	require.Zero(t, r.Pending())
}

func TestDownlink(t *testing.T) {
	d := NewDevice("d", "t", "p", 0, 60000, false)
	d.Receive("none", "", 1)
	d.Done("other", 0, false, false, 0)
	d.Receive("call", "x", 73)
	d.Done("x", 200, true, true, 83)
	d.Receive("call", "x", 90)
	d.Done("x", 200, false, true, 103)
	d.Receive("call", "x", 105)
	require.Equal(t, &Downlink{
		DeviceID: "d", ID: "x", Method: "call", FirstMS: 73, SecondMS: 90, Received: 3,
		Executed: 1, Code: 200, RepliedMS: 83,
	}, d.Downlinks["x"])
}
