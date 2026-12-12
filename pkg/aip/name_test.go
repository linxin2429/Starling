package aip_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
)

var (
	errProductNotFound = errorx.NotFound("PRODUCT_NOT_FOUND", "产品不存在")
	errVersionNotFound = errorx.NotFound("THING_MODEL_VERSION_NOT_FOUND", "物模型版本不存在")
)

func TestParseNames(t *testing.T) {
	t.Parallel()
	id := uuid.Must(uuid.NewV7())
	got, err := aip.ParseID(id.String(), errProductNotFound)
	require.NoError(t, err)
	assert.Equal(t, id, got)

	got, err = aip.ParseName("products/"+id.String(), "products", errProductNotFound)
	require.NoError(t, err)
	assert.Equal(t, id, got)

	pid, child, err := aip.ParseChildName("products/"+id.String()+"/thingModelVersions/3", "products",
		"thingModelVersions", errVersionNotFound)
	require.NoError(t, err)
	assert.Equal(t, id, pid)
	assert.Equal(t, "3", child)
}

func TestParseNamesErrors(t *testing.T) {
	t.Parallel()
	id := uuid.Must(uuid.NewV7()).String()
	parseID := func(s string) error {
		_, err := aip.ParseID(s, errProductNotFound)
		return err
	}
	parseName := func(s string) error {
		_, err := aip.ParseName(s, "products", errProductNotFound)
		return err
	}
	parseChild := func(s string) error {
		_, _, err := aip.ParseChildName(s, "products", "thingModelVersions", errVersionNotFound)
		return err
	}
	tests := []struct {
		name  string
		parse func(string) error
		in    string
		want  error
	}{
		{"id_empty", parseID, "", errProductNotFound},
		{"id_invalid", parseID, "x", errProductNotFound},
		{"id_nil", parseID, uuid.Nil.String(), errProductNotFound},
		{"name_wrong_collection", parseName, "categories/" + id, errProductNotFound},
		{"name_extra_segment", parseName, "products/" + id + "/x", errProductNotFound},
		{"name_empty_id", parseName, "products/", errProductNotFound},
		{"name_bare_id", parseName, id, errProductNotFound},
		{"name_invalid_id", parseName, "products/x", errProductNotFound},
		{"child_wrong_collection", parseChild, "products/" + id + "/topicClasses/3", errVersionNotFound},
		{"child_wrong_parent", parseChild, "categories/" + id + "/thingModelVersions/3", errVersionNotFound},
		{"child_invalid_parent", parseChild, "products/x/thingModelVersions/3", errVersionNotFound},
		{"child_empty_id", parseChild, "products/" + id + "/thingModelVersions/", errVersionNotFound},
		{"child_missing_id", parseChild, "products/" + id + "/thingModelVersions", errVersionNotFound},
		{"child_extra_segment", parseChild, "products/" + id + "/thingModelVersions/3/x", errVersionNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.ErrorIs(t, tt.parse(tt.in), tt.want)
		})
	}
}
