package ruleengine

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"
)

func exampleState() Snapshot {
	return Snapshot{
		Key:       StateKey{TenantID: "t", BindingID: "b", ObjectType: "DEVICE", ObjectID: "a", NodeID: "hot", Epoch: "first"},
		ValidFrom: wall(0), Revision: 1, Semantic: [32]byte{1}, Generation: 1, FireTime: wall(3),
		Queue: []Observation{{
			Time: wall(1), Received: wall(1), Cause: Cause{MID: "m", RootMID: "m"},
			Values: map[string]Reading{"obs.t": {Value: decimal(9)}},
		}},
	}
}

func exampleCursor() Cursor {
	return Cursor{
		PlanDigest: [32]byte{1}, Steps: 1, Cause: Cause{MID: "m", RootMID: "m"}, EventTime: wall(1), Deadline: wall(5),
		Pending: map[string]Pending{"send": {NodeID: "send", Deadline: wall(3)}},
	}
}

func signedFixture(header string, data []byte) []byte {
	sum := sha256.Sum256(data)
	return append(append([]byte(header), sum[:]...), data...)
}

func FuzzCheckpoint(f *testing.F) {
	state, err := exampleState().MarshalBinary()
	if err != nil {
		f.Fatal(err)
	}
	cursor, err := exampleCursor().MarshalBinary()
	if err != nil {
		f.Fatal(err)
	}
	f.Add(false, state[len(stateHeader)+sha256.Size:])
	f.Add(true, cursor[len(cursorHeader)+sha256.Size:])
	f.Add(false, []byte(`{"Revision":0,"Revision":1}`))
	f.Fuzz(func(t *testing.T, isCursor bool, data []byte) {
		if len(data) > maxCheckpoint {
			return
		}
		if isCursor {
			var c Cursor
			if c.UnmarshalBinary(signedFixture(cursorHeader, data)) != nil {
				return
			}
			b, err := c.MarshalBinary()
			if err != nil && !errors.Is(err, ErrBudget) {
				t.Fatal(err)
			}
			if err == nil && c.UnmarshalBinary(b) != nil {
				t.Fatal("bad cursor round trip")
			}
			return
		}
		var s Snapshot
		if s.UnmarshalBinary(signedFixture(stateHeader, data)) != nil {
			return
		}
		b, err := s.MarshalBinary()
		if err != nil && !errors.Is(err, ErrBudget) {
			t.Fatal(err)
		}
		if err == nil && s.UnmarshalBinary(b) != nil {
			t.Fatal("bad state round trip")
		}
	})
}

func TestCheckpointCorruption(t *testing.T) {
	s := exampleState()
	b, err := s.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	bad := bytes.Clone(b)
	bad[len(b)-1] ^= 1
	for _, corrupt := range [][]byte{
		bad, nil, make([]byte, maxCheckpoint+1), b[1:],
		signedFixture(stateHeader, []byte(`{"Revision":-1}`)), signedFixture(stateHeader, []byte(`{"unknown":true}`)),
	} {
		if s.UnmarshalBinary(corrupt) == nil {
			t.Fatal("corrupt accepted")
		}
		original, err := s.MarshalBinary()
		if err != nil || !bytes.Equal(original, b) {
			t.Fatal("failed reload changed active state")
		}
	}
	s.Queue = append(s.Queue, s.Queue[0])
	if _, err = s.MarshalBinary(); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	s = exampleState()
	s.Key.TenantID = strings.Repeat("t", maxCheckpoint)
	if _, err = s.MarshalBinary(); !errors.Is(err, ErrBudget) {
		t.Fatal(err)
	}
	c := exampleCursor()
	if c.UnmarshalBinary(b) == nil {
		t.Fatal("cross-version state")
	}
	if c.UnmarshalBinary(signedFixture(cursorHeader, []byte(`{}`))) == nil {
		t.Fatal("empty cursor")
	}
	c.Pending["send"] = Pending{NodeID: "send", Parent: "parallel", Branch: "a", Deadline: wall(3)}
	if _, err = c.MarshalBinary(); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	c.Joins = map[string]Barrier{"parallel": {NodeID: "parallel", Deadline: wall(4), Selected: []string{"a"}, Status: map[string]string{"a": "WAITING"}}}
	if _, err = c.MarshalBinary(); err != nil {
		t.Fatal(err)
	}
	copyCursor := c.clone()
	copyCursor.Joins["parallel"].Status["a"] = "FAILED"
	if c.Joins["parallel"].Status["a"] != "WAITING" {
		t.Fatal("leaked map")
	}
	c.Params = map[string]Value{"a": {Type: Int, Bool: true}}
	if _, err = c.MarshalBinary(); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}
