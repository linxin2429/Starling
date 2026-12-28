package data

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
)

func TestAuditResourceIdentity(t *testing.T) {
	for _, tc := range []struct {
		kind, path string
		resource   proto.Message
	}{
		{"alarm", "alarms", &v1.Alarm{}},
		{"policy", "alarmPolicies", &v1.AlarmPolicy{}},
		{"template", "alarmTemplates", &v1.AlarmTemplate{}},
		{"silence", "alarmSilences", &v1.AlarmSilence{}},
		{"on_call_group", "onCallGroups", &v1.OnCallGroup{}},
		{"record", "alarmRecords", &v1.AlarmRecord{}},
		{"note", "alarmNotes", &v1.AlarmNote{}},
		{"export", "alarmExportTasks", &v1.AlarmExportTask{}},
	} {
		name, prefix := auditResource(tc.kind)
		require.Equal(t, string(tc.resource.ProtoReflect().Descriptor().Name()), name)
		require.Equal(t, tc.path, prefix)
	}
}
