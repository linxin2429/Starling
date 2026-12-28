package data

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

func TestScopeIdentity(t *testing.T) {
	t.Parallel()
	id, other := idgen.New(), idgen.New()
	device := func(id uuid.UUID, revision int64) *biz.ScopeRow {
		return &biz.ScopeRow{Device: &biz.ScopeDevice{ID: id, Revision: revision}}
	}
	d := device(id, 1)
	g := &biz.ScopeRow{Group: &biz.ScopeGroup{ID: id, Revision: 1}}
	m := &biz.ScopeRow{Member: &biz.ScopeMember{GroupID: id, DeviceID: other}}
	ambiguous := &biz.ScopeRow{Device: d.Device, Group: g.Group}
	for _, tc := range []struct {
		name          string
		before, after *biz.ScopeRow
		kind          string
	}{
		{"device_create", nil, d, "device.created"},
		{"device_update", d, device(id, 3), "device.updated"},
		{"group_delete", g, nil, "group.deleted"},
		{"member_add", nil, m, "member.added"},
		{"member_remove", m, nil, "member.removed"},
		{"empty", nil, nil, ""},
		{"missing_id", nil, device(uuid.Nil, 1), ""},
		{"version", d, d, ""},
		{"changed_key", d, device(other, 2), ""},
		{"changed_kind", g, device(id, 2), ""},
		{"duplicate_kind", nil, ambiguous, ""},
		{"invalid_before", ambiguous, d, ""},
		{"member_update", m, m, ""},
		{"unknown", nil, &biz.ScopeRow{}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			kind, key := scopeIdentity(biz.ScopeDelta{Before: tc.before, After: tc.after})
			assert.Equal(t, tc.kind, kind)
			if tc.kind == "" {
				assert.Equal(t, uuid.Nil, key)
			} else {
				assert.Equal(t, id, key)
			}
		})
	}
}

func TestScopeNoticesBudget(t *testing.T) {
	t.Parallel()
	version := scopeVersion{HeadSeq: 13, ChangedAt: testStart}
	group := idgen.New()
	ds := make([]biz.ScopeDelta, 0, 2*501)
	for range 501 {
		id := idgen.New()
		ds = append(ds, biz.ScopeDelta{After: &biz.ScopeRow{Device: &biz.ScopeDevice{ID: id, Revision: 1}}},
			biz.ScopeDelta{After: &biz.ScopeRow{Member: &biz.ScopeMember{GroupID: group, DeviceID: id}}})
	}
	for _, tc := range []struct {
		size int
		full bool
	}{{500, false}, {501, true}} {
		notices := scopeNotices(version, testTenant, ds[:tc.size*2])
		require.Len(t, notices, 2)
		devices := notices[0].payload.(*devicev1.DeviceUpdatedPayload)
		members := notices[1].payload.(*devicev1.GroupMembersChangedPayload)
		for _, n := range notices {
			assert.Equal(t, testTenant, n.subject)
			assert.Equal(t, version.HeadSeq, n.version)
			assert.Less(t, proto.Size(n.payload), 64<<10)
		}
		assert.Equal(t, tc.full, devices.GetFullRefresh())
		assert.Equal(t, tc.full, members.GetFullRefresh())
		if tc.full {
			assert.Empty(t, devices.GetDeviceIds())
			assert.Empty(t, members.GetAddedIds())
		} else {
			assert.Len(t, devices.GetDeviceIds(), tc.size)
			assert.Len(t, members.GetAddedIds(), tc.size)
		}
	}
	tombstone := biz.ScopeDelta{Before: &biz.ScopeRow{Group: &biz.ScopeGroup{ID: group, Revision: 2}}}
	notice := scopeNotices(version, testTenant, []biz.ScopeDelta{tombstone, ds[1]})
	members := notice[0].payload.(*devicev1.GroupMembersChangedPayload)
	require.True(t, members.GetFullRefresh())
	require.Empty(t, members.GetAddedIds())
	assert.Equal(t, devicev1.GroupMembersChangedPayload_KIND_DELETED, members.GetKind())
}

func TestScopeNoticeFields(t *testing.T) {
	t.Parallel()
	before := biz.ScopeDevice{ID: idgen.New(), Revision: 1, Tags: map[string]string{"old": "x", "same": "secret", "v": "x"}}
	after := before
	after.Revision++
	after.DisplayName, after.Disabled, after.OrgID = "name", true, idgen.New()
	after.Tags = map[string]string{"new": "secret", "same": "secret", "v": "secret"}
	n := scopeNotices(scopeVersion{HeadSeq: 2, ChangedAt: testStart}, testTenant, []biz.ScopeDelta{
		{Before: &biz.ScopeRow{Device: &before}, After: &biz.ScopeRow{Device: &after}},
	})
	require.Len(t, n, 1)
	p := n[0].payload.(*devicev1.DeviceUpdatedPayload)
	assert.Equal(t, []string{"department_id", "disabled", "display_name", "tags.new", "tags.old", "tags.v"}, p.GetChangedFields())
	assert.NotContains(t, p.String(), "secret")
}
