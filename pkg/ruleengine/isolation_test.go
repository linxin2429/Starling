package ruleengine

import (
	"go/parser"
	"go/token"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

// 试跑接口只接收数据，任何宿主连接或回调一旦能传入就应在构建时暴露。
func TestSimulationIsolation(t *testing.T) {
	visited := make(map[reflect.Type]bool)
	var inspect func(reflect.Type)
	inspect = func(v reflect.Type) {
		if visited[v] || v == reflect.TypeFor[time.Time]() {
			return
		}
		visited[v] = true
		switch v.Kind() {
		case reflect.Interface, reflect.Func, reflect.Chan, reflect.UnsafePointer, reflect.Uintptr:
			t.Fatalf("runtime port in material: %s", v)
		case reflect.Slice, reflect.Pointer, reflect.Array:
			inspect(v.Elem())
		case reflect.Map:
			inspect(v.Key())
			inspect(v.Elem())
		case reflect.Struct:
			for i := range v.NumField() {
				inspect(v.Field(i).Type)
			}
		default:
		}
	}
	inspect(reflect.TypeFor[Simulation]())
	inspect(reflect.TypeFor[Decision]())
	sources, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range sources {
		name := file.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		tree, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range tree.Imports {
			path, err := strconv.Unquote(spec.Path.Value)
			if err != nil || !pureDependency(path) {
				t.Errorf("%s: forbidden execution port %s", name, path)
			}
		}
	}
}

func pureDependency(path string) bool {
	switch path {
	case "bytes", "cmp", "container/heap", "context", "crypto/sha256", "encoding/binary", "encoding/hex", "encoding/json/v2",
		"errors", "fmt", "maps", "math", "reflect", "slices", "strconv", "strings", "time", "unicode/utf8",
		"github.com/linxin2429/Starling/pkg/cronexpr", "github.com/expr-lang/expr":
		return true
	default:
		return strings.HasPrefix(path, "github.com/expr-lang/expr/")
	}
}

func TestEveryExternalActionNeedsEvidence(t *testing.T) {
	for _, spec := range effects() {
		if spec.kind == Script || spec.kind == CallScene || spec.kind == Delay {
			continue
		}
		t.Run(string(spec.kind), func(t *testing.T) {
			a := &Action{Kind: spec.kind, Target: "fixed", Revision: 2, Next: "success", OnFailure: "failure", Timeout: time.Second}
			switch a.Kind {
			case ManagedSignal:
				a.Target, a.Signal = "", "RAISE"
			case Signal:
				a.Signal = "CLEAR"
			case Notify:
				a.Timeout = time.Minute
			case SetProperty, InvokeService, M2M, PublishTopic:
				a.Method = "method"
			case EnableScene, DisableScene:
				a.BindingID, a.VersionID = "binding", "version"
			default:
			}
			d := Definition{FormatVersion: 1, EntryID: "issue", Trigger: Trigger{Kind: Manual}, Nodes: []Node{
				{ID: "issue", Version: 1, Action: a}, notifyNode("success"), notifyNode("failure"),
			}}
			p := compileTest(t, d)
			in := sampleManual(100)
			pending := runSimulation(t, p, in)
			if len(pending.Pending) != 1 || len(actionPaths(pending)) != 1 {
				t.Fatal(pending)
			}
			in.End = wall(a.Timeout.Milliseconds() + 1)
			if got := runSimulation(t, p, in); len(got.Pending) != boolCount(a.Kind == Notify) || len(actionPaths(got)) != 1 {
				t.Fatal(got)
			}
			for _, status := range []string{"SUCCEEDED", "FAILED", "UNKNOWN"} {
				in.Receipts = []Fixture{receiptAt("issue", status, 10, 1), receiptAt("issue", status, 20, 1)}
				result := runSimulation(t, p, in)
				calls := actionPaths(result)
				if len(calls) != 1+boolCount(status != "UNKNOWN") {
					t.Fatal(status, calls)
				}
				if status == "SUCCEEDED" && calls[1] != "success" || status == "FAILED" && calls[1] != "failure" {
					t.Fatal(calls)
				}
			}
		})
	}
}
