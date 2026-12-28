package ruleengine

import (
	"strings"
	"testing"
)

func TestMaterialClipping(t *testing.T) {
	p := compileTest(t, fridge())
	in := coldInputs(false)
	in.InputBytes = simBytes + 1
	for i := range in.Samples {
		in.Samples[i].InputBytes = 80
	}
	got := runSimulation(t, p, in)
	if got.Status != "TRUNCATED" || got.Reason != "INPUT_BYTES" || got.Processed != 15 {
		t.Fatal(got.Status, got.Processed, got.Reason)
	}
	last := got.Trace[len(got.Trace)-1]
	if last.Kind != "UNPROCESSED" || last.Ordinal != 16 {
		t.Fatal(last)
	}
	in.Samples[2].InputBytes = -1
	if got = runSimulation(t, p, in); got.Status != "NOT_REPRODUCIBLE" {
		t.Fatal(got.Status)
	}
	in = coldInputs(false)
	in.Samples[9].Key = strings.Repeat("a", simBytes)
	got = runSimulation(t, p, in)
	if got.Status != "TRUNCATED" || got.Reason != "INPUT_BYTES" || got.Processed != 9 || in.Samples[9].InputBytes != 0 {
		t.Fatal(got.Status, got.Processed, got.Reason)
	}
	in = coldInputs(false)
	in.InputBytes = simBytes + 1
	got = runSimulation(t, p, in)
	if got.Status != "TRUNCATED" || got.Processed != 0 || len(got.Trace) != 1 || got.Trace[0].Ordinal != 1 {
		t.Fatal(got)
	}
}
