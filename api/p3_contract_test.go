package api_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
)

// TestP3EventFieldNumbers 固定 P2 读者可忽略的增量字段与处理凭证的位置及存在性。
func TestP3EventFieldNumbers(t *testing.T) {
	type field struct {
		name     protoreflect.Name
		number   protoreflect.FieldNumber
		kind     protoreflect.Kind
		presence bool
	}
	for _, test := range []struct {
		msg    proto.Message
		fields []field
	}{
		{&eventv1.DeviceEvent{}, []field{
			{"hop", 12, protoreflect.Int32Kind, false},
			{"root_mid", 13, protoreflect.StringKind, false},
			{"causation_mid", 14, protoreflect.StringKind, false},
		}},
		{&eventv1.PropertyPoint{}, []field{{"rule_eligible", 4, protoreflect.BoolKind, true}}},
		{&eventv1.PropertyReport{}, []field{
			{"source_seq", 4, protoreflect.Int64Kind, false},
			{"source_epoch", 5, protoreflect.StringKind, false},
			{"source_partition", 6, protoreflect.Uint32Kind, true},
		}},
		{&eventv1.CommandRecord{}, []field{
			{"action_id", 22, protoreflect.StringKind, false},
			{"delivery_unconfirmed", 23, protoreflect.BoolKind, true},
			{"terminal_revision", 24, protoreflect.Int64Kind, true},
		}},
		{&eventv1.TimerFired{}, []field{
			{"cron_revision", 10, protoreflect.Int64Kind, false},
			{"occurrence_id", 11, protoreflect.StringKind, false},
			{"occurrence_seq", 12, protoreflect.Int64Kind, false},
		}},
		{&eventv1.IngestReceiptBatch{}, []field{
			{"mid", 1, protoreflect.StringKind, false},
			{"source_epoch", 2, protoreflect.StringKind, false},
			{"source_kind", 3, protoreflect.EnumKind, false},
			{"source_partition", 4, protoreflect.Uint32Kind, true},
			{"script_pool", 5, protoreflect.StringKind, true},
			{"source_sequences", 6, protoreflect.Int64Kind, false},
			{"max_retry_seq", 7, protoreflect.Int64Kind, false},
			{"max_event_seq", 8, protoreflect.Int64Kind, false},
		}},
	} {
		d := test.msg.ProtoReflect().Descriptor()
		for _, want := range test.fields {
			got := d.Fields().ByName(want.name)
			if got == nil || got.Number() != want.number || got.Kind() != want.kind || got.HasPresence() != want.presence {
				t.Errorf("%s.%s 应为字段 %d、类型 %s、存在性 %t", d.FullName(), want.name, want.number, want.kind, want.presence)
			}
		}
	}
}

// p2Descriptor 按合入基线的字段集重建只认识旧字段的动态读者，无需在同一进程注册两份同名协议。
func p2Descriptor(t *testing.T, msg proto.Message) protoreflect.MessageDescriptor {
	t.Helper()
	d := msg.ProtoReflect().Descriptor()
	file := protodesc.ToFileDescriptorProto(d.ParentFile())
	file.SourceCodeInfo = nil
	for _, m := range file.GetMessageType() {
		switch m.GetName() {
		case "DeviceEvent":
			m.Field = slices.DeleteFunc(m.Field, func(f *descriptorpb.FieldDescriptorProto) bool {
				return f.GetNumber() == 13 || f.GetNumber() == 14
			})
		case "PropertyReport", "PropertyPoint":
			m.Field = m.Field[:3]
			m.OneofDecl = nil
		case "CommandRecord":
			m.Field = m.Field[:21]
			m.OneofDecl = nil
		case "TimerFired":
			m.Field = m.Field[:9]
		}
	}
	legacy, err := protodesc.NewFile(file, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatalf("构造 P2 读者: %v", err)
	}
	return legacy.Messages().ByName(d.Name())
}

func wireBytes(t *testing.T, msg proto.Message) []byte {
	t.Helper()
	data, err := proto.Marshal(msg)
	if err != nil {
		t.Fatalf("编码 %T: %v", msg, err)
	}
	return data
}

// TestP3EventCompatibility 从已提交的 P2 二进制样例出发，对照旧读者忽略与原样转发未知字段两种路径。
func TestP3EventCompatibility(t *testing.T) {
	for _, test := range []struct {
		name   string
		msg    proto.Message
		extend func(*testing.T, proto.Message)
	}{
		{"iot.device.property.reported.v1", &eventv1.DeviceEvent{}, func(t *testing.T, m proto.Message) {
			ev := m.(*eventv1.DeviceEvent)
			report := ev.GetProperty()
			point := report.GetPoints()[0]
			if point.RuleEligible != nil || report.SourcePartition != nil || report.GetSourceEpoch() != "" || report.GetSourceSeq() != 0 {
				t.Fatal("旧样例不应携带规则资格和来源")
			}
			point.RuleEligible = new(false)
			report.SourceEpoch = sampleVersionID
			report.SourceSeq = 1
			report.SourcePartition = new(uint32(0))
			ev.RootMid = sampleRootID
			ev.CausationMid = sampleInputID
		}},
		{"iot.command.command.state_changed.v1", &eventv1.DeviceEvent{}, func(t *testing.T, m proto.Message) {
			ev := m.(*eventv1.DeviceEvent)
			record := ev.GetCommand()
			if record.GetActionId() != "" || record.DeliveryUnconfirmed != nil || record.TerminalRevision != nil {
				t.Fatal("旧样例不应带规则动作或终态交付证明")
			}
			record.ActionId = sampleActionID
			record.DeliveryUnconfirmed = new(false)
			record.TerminalRevision = new(record.GetRevision())
			ev.RootMid = sampleRootID
			ev.CausationMid = sampleInputID
		}},
		{"iot.scheduler.timer.fired.v1", &eventv1.TimerFired{}, func(t *testing.T, m proto.Message) {
			timer := m.(*eventv1.TimerFired)
			if timer.GetCronRevision() != 0 || timer.GetOccurrenceSeq() != 0 || timer.GetOccurrenceId() != "" {
				t.Fatal("旧计时器不应带计划发生流水")
			}
			timer.CronRevision = 2
			timer.OccurrenceId = timer.GetFireId()
			timer.OccurrenceSeq = timer.GetVersion()
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join(sampleDir, test.name+".binpb"))
			if err != nil {
				t.Fatal(err)
			}
			before := test.msg
			if err := proto.Unmarshal(data, before); err != nil {
				t.Fatal(err)
			}
			extended := proto.Clone(before)
			test.extend(t, extended)
			old := dynamicpb.NewMessage(p2Descriptor(t, before))
			for _, discard := range []bool{true, false} {
				decoder := proto.UnmarshalOptions{DiscardUnknown: discard}
				if err := decoder.Unmarshal(wireBytes(t, extended), old); err != nil {
					t.Fatal(err)
				}
				got := before.ProtoReflect().New().Interface()
				if err := proto.Unmarshal(wireBytes(t, old), got); err != nil {
					t.Fatal(err)
				}
				want := extended
				if discard {
					want = before
				}
				if !proto.Equal(got, want) {
					t.Errorf("discard_unknown=%t 往返后字段或存在性丢失", discard)
				}
			}
		})
	}
}
